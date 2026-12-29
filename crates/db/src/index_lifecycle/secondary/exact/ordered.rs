//! Ordered range serving over one request read view.

use std::collections::VecDeque;
use std::num::NonZeroUsize;

use helix_planner::ir::RangeScanIteration;

use super::equality_lane::HeldRows;
use super::*;

/// Request-local cancellation and observation boundary. Never retains a DB.
pub(crate) trait ExactRangeScanProgress: Sync {
    fn checkpoint(&self) -> Result<()>;
    fn entry_visited(&self) {}
    /// `records` authoritative records are read by one storage read.
    fn authoritative_reads(&self, _records: usize) {}
    fn authoritative_decode(&self) {}
    fn stale_candidate(&self) {}
    fn fallback_scan(&self) {}
    fn retained_ids(&self, _count: usize) {}
    /// The request's memory budget, which admits what a scan buffers.
    fn budget(&self) -> Option<&query_resources::Budget> {
        None
    }
    /// The request's extra concurrent reads. Without them a scan keeps one
    /// read in flight.
    fn shared_reads(&self) -> Option<&query_resources::shared_reads::SharedIndexReads> {
        None
    }
}

#[cfg(any(test, feature = "index-lifecycle-testing"))]
pub(crate) struct UnobservedRangeScan;

#[cfg(any(test, feature = "index-lifecycle-testing"))]
impl ExactRangeScanProgress for UnobservedRangeScan {
    fn checkpoint(&self) -> Result<()> {
        Ok(())
    }
}

/// A checked entry is owned so the iterator can advance without retaining a row.
struct CheckedEntry {
    owner: IndexEntityId,
    value: CanonicalRangeValue,
}

// The incremental cursor retains admitted owners; eager callers borrow their
// existing sets. Both representations test membership without per-row allocation.
enum Membership<'a> {
    Borrowed(&'a [&'a roaring::RoaringTreemap]),
    Owned(&'a [bitmap::Bitmap]),
}

/// One index's serving lane, which parses and checks its entries.
#[derive(Clone, Copy)]
struct Lane<'a> {
    handle: &'a ActiveIndexHandle,
    lane: SecondaryEntryLane,
}

impl Lane<'_> {
    fn checked_entry(
        self,
        row: slatedb::KeyValue,
        progress: &dyn ExactRangeScanProgress,
    ) -> Result<CheckedEntry> {
        progress.entry_visited();
        let IndexKey::Data {
            kind: ScopedKey::SecondaryEntry(key),
            ..
        } = IndexKey::parse_from_slice(self.handle.scope(), &row.key)?
        else {
            return Err(corruption(
                "secondary range prefix yielded another key kind",
            ));
        };
        if key.index_id() != self.handle.index_id()
            || key.generation() != self.handle.generation()
            || key.lane() != self.lane
        {
            return Err(corruption(
                "secondary range entry escaped its exact serving prefix",
            ));
        }
        let Some(owner) = key.entity_id() else {
            return Err(corruption("secondary range entry omitted its owner"));
        };
        let value_owner = decode_secondary_entry_value(
            self.handle.index_id(),
            self.handle.generation(),
            self.lane,
            &row.value,
        )?;
        if owner != value_owner {
            return Err(corruption(
                "secondary range entry key/value owners disagree",
            ));
        }
        let Some(value) = key.range_value() else {
            return Err(corruption("secondary range entry omitted its range value"));
        };
        Ok(CheckedEntry {
            owner,
            value: value.clone(),
        })
    }

    /// This lane's entries within `bounds`, as `options` reads them.
    async fn scan(
        self,
        reader: &(impl DbReadOps + Sync),
        bounds: (Bound<Bytes>, Bound<Bytes>),
        options: &slatedb::config::ScanOptions,
    ) -> Result<slatedb::DbIterator> {
        let prefix = IndexKey::data_prefix(
            self.handle.scope(),
            ScopedKey::secondary_lane_prefix(
                self.handle.index_id(),
                self.handle.generation(),
                self.lane,
            ),
        );
        Ok(reader
            .scan_prefix_with_options(prefix, bounds, options)
            .await?)
    }
}

/// Entries a scan beside an equality reads one block at a time before it reads
/// the rest of its range [`READ_AHEAD_BYTES`] at a time.
///
/// Read many blocks at a time from its start, a query for one row takes up to
/// three quarters longer with cached blocks. One that ends within these
/// entries pays nothing, and one that ends soon after them takes up to 5%
/// longer. With no block cached, and 15 ms and 100 MB/s per object read,
/// counting 4,000 of 20,000 rows takes 0.9 seconds less than reading one block
/// at a time.
const ENTRIES_BEFORE_READ_AHEAD: usize = 256;

/// Bytes one storage read fetches of a range or a lane that is read ahead.
const READ_AHEAD_BYTES: usize = 64 * 1024;

/// The bytes of driver entries a [race](DriverRows::race) buffers before it
/// stops, so a buffer is larger by at most one entry.
///
/// That is some 17,000 integer entries, or 4,000 of 200-byte strings; a race
/// that stops within them reads the driver once. Reading the rest again made
/// counts over larger in-memory ranges take up to 1.4 times as long as an
/// unbounded buffer did; a buffer of 4 MiB saved 6% of that.
const RACE_BUFFER_BYTES: usize = 1024 * 1024;

/// How much one storage read of a scan fetches.
pub(super) enum Fetch {
    /// One block, to the scan's end.
    Block,
    /// One block, for this many more entries; the rest is then to be opened
    /// again as [`Self::Ahead`].
    BlockUntilWide(usize),
    /// [`READ_AHEAD_BYTES`], to the scan's end.
    Ahead,
}

impl Fetch {
    /// The options that open a scan read this way, in ascending order.
    pub(super) fn options(&self) -> slatedb::config::ScanOptions {
        let options = slatedb::config::ScanOptions::default();
        match self {
            Self::Block | Self::BlockUntilWide(_) => options,
            Self::Ahead => options.with_read_ahead_bytes(READ_AHEAD_BYTES),
        }
    }

    /// Count an entry read.
    pub(super) fn entry_read(&mut self) {
        if let Self::BlockUntilWide(entries) = self {
            *entries = entries.saturating_sub(1);
        }
    }

    /// Whether the rest of the scan is to be opened again as [`Self::Ahead`].
    pub(super) fn wide(&self) -> bool {
        matches!(self, Self::BlockUntilWide(0))
    }
}

/// An open scan of a driver range, with what opened it, so that the rest of
/// the range can be [opened again](Self::reopen_after).
struct DriverScan {
    bounds: (Bound<Bytes>, Bound<Bytes>),
    iteration: RangeScanIteration,
    fetch: Fetch,
    rows: slatedb::DbIterator,
}

impl DriverScan {
    async fn open(
        reader: &(impl DbReadOps + Sync),
        lane: Lane<'_>,
        bounds: (Bound<Bytes>, Bound<Bytes>),
        iteration: RangeScanIteration,
        fetch: Fetch,
    ) -> Result<Self> {
        let options = fetch.options().with_order(match iteration {
            RangeScanIteration::Forward => slatedb::IterationOrder::Ascending,
            RangeScanIteration::Reverse => slatedb::IterationOrder::Descending,
        });
        Ok(Self {
            rows: lane.scan(reader, bounds.clone(), &options).await?,
            bounds,
            iteration,
            fetch,
        })
    }

    async fn next(
        &mut self,
        lane: Lane<'_>,
        progress: &dyn ExactRangeScanProgress,
    ) -> Result<Option<CheckedEntry>> {
        let Some(row) = self.rows.next().await? else {
            return Ok(None);
        };
        self.fetch.entry_read();
        lane.checked_entry(row, progress).map(Some)
    }

    /// Open the range after `last`, an entry of this scan, or answer `None`
    /// when no key is left there. A scan to be read ahead once it is wide is
    /// read ahead from here on.
    ///
    /// This is the only way to open a scan again. It consumes the scan and
    /// the new one holds only the rest of its range, so opening that one again
    /// neither repeats nor skips an entry.
    async fn reopen_after(
        self,
        reader: &(impl DbReadOps + Sync),
        lane: Lane<'_>,
        last: &CheckedEntry,
        progress: &dyn ExactRangeScanProgress,
    ) -> Result<Option<Self>> {
        let after = Bound::Excluded(last.value.entity_key_suffix(last.owner.get()));
        let (start, end) = self.bounds;
        let rest = match self.iteration {
            RangeScanIteration::Forward => (after, end),
            RangeScanIteration::Reverse => (start, after),
        };
        // Storage panics on a range that holds no key, such as the rest of one
        // whose first key was just read in reverse.
        if let (
            Bound::Included(start) | Bound::Excluded(start),
            Bound::Included(end) | Bound::Excluded(end),
        ) = &rest
            && start >= end
        {
            return Ok(None);
        }
        progress.checkpoint()?;
        if let Some(budget) = progress.budget() {
            budget.record_reads(query_resources::StorageReadUsage {
                scans: 1,
                ..Default::default()
            });
        }
        let fetch = match self.fetch {
            Fetch::Block => Fetch::Block,
            Fetch::BlockUntilWide(_) | Fetch::Ahead => Fetch::Ahead,
        };
        Self::open(reader, lane, rest, self.iteration, fetch)
            .await
            .map(Some)
    }
}

/// A driver range's index entries: those a [race](Self::race) buffered,
/// then the rest of its scan.
#[derive(Default)]
struct DriverRows {
    buffered: VecDeque<CheckedEntry>,
    /// Admits `buffered` until it drains.
    memory: Option<query_resources::Reservation>,
    live: Option<DriverScan>,
}

impl DriverRows {
    /// The entries of `lane` within `bounds`, checked against `residual`.
    async fn open(
        reader: &(impl DbReadOps + Sync),
        lane: Lane<'_>,
        bounds: (Bound<Bytes>, Bound<Bytes>),
        iteration: RangeScanIteration,
        residual: &[ResidualCheck],
    ) -> Result<Self> {
        let beside_equality = residual
            .iter()
            .any(|residual| matches!(residual, ResidualCheck::Equality(_)));
        let fetch = if beside_equality {
            Fetch::BlockUntilWide(ENTRIES_BEFORE_READ_AHEAD)
        } else {
            Fetch::Block
        };
        Ok(Self {
            live: Some(DriverScan::open(reader, lane, bounds, iteration, fetch).await?),
            ..Self::default()
        })
    }

    /// The next entry. The one that makes a scan beside an equality wide opens
    /// the rest of it again, to be read ahead.
    async fn next(
        &mut self,
        reader: &(impl DbReadOps + Sync),
        lane: Lane<'_>,
        progress: &dyn ExactRangeScanProgress,
    ) -> Result<Option<CheckedEntry>> {
        let Some(entry) = self.buffered.pop_front() else {
            let Some(scan) = &mut self.live else {
                return Ok(None);
            };
            let Some(entry) = scan.next(lane, progress).await? else {
                self.live = None;
                return Ok(None);
            };
            if let Some(wide) = self.live.take_if(|scan| scan.fetch.wide()) {
                self.live = wide.reopen_after(reader, lane, &entry, progress).await?;
            }
            return Ok(Some(entry));
        };
        if self.buffered.is_empty() {
            self.memory = None;
        }
        Ok(Some(entry))
    }

    /// Read the driver's entries in step with the entries of every raced
    /// `residual` range's own index, one entry of each per round, until one
    /// of them ends; the first of the driver's entries read are buffered, in
    /// order, for [`Self::next`].
    ///
    /// Once [`RACE_BUFFER_BYTES`] are buffered, the race only counts further
    /// driver entries, and the scan after the last one buffered is then opened
    /// again, read ahead beside an equality. So however many entries it reads,
    /// a race reads none more than twice, and holds that buffer and one bitmap
    /// of owners per raced range.
    ///
    /// The driver entries read here count toward those that make its scan
    /// wide. If they do and the buffer holds them all, the first entry
    /// [`Self::next`] reads after them opens the rest again.
    ///
    /// `reader` must still show what it did when the driver's scan was opened.
    /// Without an equality, it may change once this returns: no scan is opened
    /// later, not even when the buffer drains.
    ///
    /// A race that fails ends the driver, which then yields nothing rather
    /// than skip the entries that were read but not buffered.
    ///
    /// Returns the owners of the raced index that ended first, or `None`
    /// when the driver ended first or no range is raced. Either way every
    /// index read at most one entry more than the smaller of the driver and
    /// the raced index that ended, and the scan then verifies at most that
    /// many records: those of the driver's entries, or of the driver entries
    /// whose owners the returned set holds. The set's owners are unverified,
    /// so the caller keeps checking the residual on each record. Without
    /// statistics, this bounds an unlimited intersection's record reads by
    /// its smaller range, whichever the plan made the driver.
    async fn race(
        &mut self,
        reader: &(impl DbReadOps + Sync),
        driver: Lane<'_>,
        residual: &[ResidualCheck],
        progress: &dyn ExactRangeScanProgress,
    ) -> Result<Option<bitmap::Bitmap>> {
        let Some(mut scan) = self.live.take() else {
            return Ok(None);
        };
        let budget = progress.budget();
        let mut raced = Vec::new();
        for residual in residual {
            // An equality has no index to race: it is only checked on records.
            let ResidualCheck::Range(residual) = residual else {
                continue;
            };
            let Some(handle) = &residual.index else {
                continue;
            };
            let definition = handle
                .secondary_definition()
                .expect("a raced index is validated as a range index");
            let lane = Lane {
                handle,
                lane: definition_lane(definition),
            };
            let bounds = match &residual.query {
                Some(query) => secondary_range_scan_bounds(residual.direction, query)?,
                None => Some((Bound::Unbounded, Bound::Unbounded)),
            };
            let Some(bounds) = bounds else {
                return Ok(Some(bitmap::Bitmap::empty(budget)?));
            };
            progress.checkpoint()?;
            raced.push((
                lane,
                lane.scan(reader, bounds, &slatedb::config::ScanOptions::default())
                    .await?,
                bitmap::Builder::new(budget)?,
            ));
        }
        if raced.is_empty() {
            self.live = Some(scan);
            return Ok(None);
        }
        let mut buffered = VecDeque::new();
        let mut memory = budget.map(|budget| budget.reserve(0)).transpose()?;
        let mut bytes = 0;
        // Whether the driver was read past its last buffered entry.
        let mut read_past = false;
        let first_to_end = 'race: loop {
            progress.checkpoint()?;
            let Some(entry) = scan.next(driver, progress).await? else {
                break None;
            };
            if bytes < RACE_BUFFER_BYTES {
                bytes += size_of::<CheckedEntry>() + entry.value.encoded().len();
                memory
                    .as_mut()
                    .map(|memory| memory.resize(bytes))
                    .transpose()?;
                buffered.push_back(entry);
            } else {
                read_past = true;
            }
            for position in 0..raced.len() {
                progress.checkpoint()?;
                let (lane, rows, owners) = &mut raced[position];
                let Some(row) = rows.next().await? else {
                    break 'race Some(raced.swap_remove(position).2.finish());
                };
                owners.insert(lane.checked_entry(row, progress)?.owner.get())?;
            }
        };
        let live = if read_past {
            let last: &CheckedEntry = buffered
                .back()
                .expect("the buffer takes the first entry read");
            scan.reopen_after(reader, driver, last, progress).await?
        } else {
            first_to_end.is_some().then_some(scan)
        };
        *self = Self {
            buffered,
            memory,
            live,
        };
        Ok(first_to_end)
    }
}

/// Entries of one reverse tie group [`OrderedEntries`] holds at once.
pub(super) const HELD_TIES: usize = 1024;

/// The rest of one reverse tie group: the value its entries share, held once
/// however large it is, and their owners, last first.
struct HeldTies {
    value: CanonicalRangeValue,
    owners: Vec<IndexEntityId>,
}

/// A range's index entries in result order: as its scan yields them forward,
/// and in reverse one tie group at a time, each group by ascending owner. A
/// group of more than [`HELD_TIES`] entries is not held but scanned again
/// forward.
struct OrderedEntries {
    rows: DriverRows,
    iteration: RangeScanIteration,
    /// The rest of a reverse tie group small enough to hold.
    held: Option<HeldTies>,
    /// The rest of a reverse tie group too large to hold.
    ties: Option<slatedb::DbIterator>,
    /// The first entry of the next reverse tie group.
    lookahead: Option<CheckedEntry>,
}

impl OrderedEntries {
    fn new(rows: DriverRows, iteration: RangeScanIteration) -> Self {
        Self {
            rows,
            iteration,
            held: None,
            ties: None,
            lookahead: None,
        }
    }

    /// Yield no further entry.
    fn end(&mut self) {
        *self = Self::new(DriverRows::default(), self.iteration);
    }

    /// Deadlines are checked before each storage read, long runs of rows the
    /// scan will not accept included.
    async fn next(
        &mut self,
        reader: &(impl DbReadOps + Sync),
        lane: Lane<'_>,
        progress: &dyn ExactRangeScanProgress,
    ) -> Result<Option<CheckedEntry>> {
        progress.checkpoint()?;
        if let Some(HeldTies { value, owners }) = &mut self.held {
            if let Some(owner) = owners.pop() {
                return Ok(Some(CheckedEntry {
                    owner,
                    value: value.clone(),
                }));
            }
            self.held = None;
        }
        if let Some(ties) = &mut self.ties {
            if let Some(row) = ties.next().await? {
                return lane.checked_entry(row, progress).map(Some);
            }
            self.ties = None;
            progress.checkpoint()?;
        }
        let first = match self.lookahead.take() {
            Some(entry) => Some(entry),
            None => self.rows.next(reader, lane, progress).await?,
        };
        let Some(first) = first else {
            return Ok(None);
        };
        if self.iteration == RangeScanIteration::Forward {
            return Ok(Some(first));
        }
        let CheckedEntry { owner, value } = first;
        let mut last = owner;
        let mut owners = Vec::new();
        let mut fits = true;
        loop {
            progress.checkpoint()?;
            let Some(entry) = self.rows.next(reader, lane, progress).await? else {
                break;
            };
            if value != entry.value {
                self.lookahead = Some(entry);
                break;
            }
            fits &= owners.len() + 1 < HELD_TIES;
            if fits {
                owners.push(std::mem::replace(&mut last, entry.owner));
                progress.retained_ids(owners.len() + 1);
            }
        }
        if fits {
            self.held = Some(HeldTies {
                value: value.clone(),
                owners,
            });
            return Ok(Some(CheckedEntry { owner: last, value }));
        }
        progress.checkpoint()?;
        progress.fallback_scan();
        let mut ties = lane
            .scan(
                reader,
                (
                    Bound::Included(value.entity_key_suffix(u64::MIN)),
                    Bound::Included(value.entity_key_suffix(u64::MAX)),
                ),
                &slatedb::config::ScanOptions::default(),
            )
            .await?;
        let Some(row) = ties.next().await? else {
            return Err(corruption("a scanned tie group is empty when read again"));
        };
        self.ties = Some(ties);
        lane.checked_entry(row, progress).map(Some)
    }
}

/// The most records one scan reads together, and the most entries one with an
/// unknown demand reads ahead to find them.
///
/// An unlimited scan beside an equality reads the record of every matching
/// row in its range, mostly from blocks far apart. Reading every row of the
/// label the equality index does not hold, in ID order, reads more records but
/// can read adjacent blocks at once. So where half of 20,000 rows or more
/// match, with no block cached and 15 ms and 100 MB/s per object read, counting
/// 2,000 to 4,000 of them takes up to 1.7 times as long as that. Groups of
/// 1,024 or 4,096 records are barely faster, as few of their blocks are
/// adjacent, and scanning every record between them takes up to six times as
/// long once blocks are cached. Twice as many concurrent reads take about as long as
/// reading every row, and 2 to 3% longer once blocks are cached. With cached
/// blocks, or a disk cache of whole object parts, it takes no longer than
/// reading every row, and where a tenth of the rows match it is several times
/// faster uncached.
pub(super) const RECORDS_TOGETHER: usize = helix_planner::cost::RECORD_BATCH_ROWS as usize;

/// What one scan has read and learnt from it, kept as long as the scan.
pub(super) struct CheckState {
    /// The rows each residual check is known not to admit, in their order.
    pub(super) held: Vec<HeldRows>,
    /// Whether a residual equality is checked, so most records read may be
    /// rejected.
    beside_equality: bool,
    /// Index entries read so far.
    entries: usize,
    /// Records read so far.
    pub(super) records: usize,
    /// Rows accepted so far.
    pub(super) accepted: usize,
}

impl CheckState {
    pub(super) fn new(residual: &[ResidualCheck]) -> Self {
        Self {
            held: residual.iter().map(HeldRows::of).collect(),
            beside_equality: residual
                .iter()
                .any(|residual| matches!(residual, ResidualCheck::Equality(_))),
            entries: 0,
            records: 0,
            accepted: 0,
        }
    }

    /// How many records a scan that takes at most `demand` more rows, or an
    /// unknown number, reads together next.
    ///
    /// Beside an equality no index holds, most records may be rejected, so
    /// the number grows with the records read so far, up to
    /// [`RECORDS_TOGETHER`] and never past `demand`. While a rejected record
    /// may still teach the scan which rows to skip, it is also at most
    /// [`PARALLEL_INDEX_READS`] or a quarter of the rows accepted so far,
    /// whichever is more. All but the first of these may be of rows that,
    /// reading one record at a time, the scan would have learnt to skip.
    /// Other scans read one record at a time.
    ///
    /// [`PARALLEL_INDEX_READS`]: query_resources::shared_reads::PARALLEL_INDEX_READS
    pub(super) fn records_together(&self, demand: Option<NonZeroUsize>) -> usize {
        if !self.beside_equality {
            return 1;
        }
        let most = if self.held.iter().any(HeldRows::learning) {
            query_resources::shared_reads::PARALLEL_INDEX_READS
                .get()
                .max(self.accepted / 4)
        } else {
            RECORDS_TOGETHER
        };
        (self.records + 1)
            .min(most)
            .min(RECORDS_TOGETHER)
            .min(demand.map_or(usize::MAX, NonZeroUsize::get))
    }
}

/// All phases, including stale-entry recovery, share this exact read view.
struct RangeScan<'a, R> {
    reader: &'a R,
    handle: &'a ActiveIndexHandle,
    definition: &'a ValidatedSecondaryIndexDefinition,
    direction: StorageRangeIndexDirection,
    lane: SecondaryEntryLane,
    query: Option<&'a SecondaryRangeQuery>,
    residual: &'a [ResidualCheck],
    state: &'a mut CheckState,
    membership: Membership<'a>,
    progress: &'a dyn ExactRangeScanProgress,
}

impl<R: DbReadOps + Sync> RangeScan<'_, R> {
    fn lane(&self) -> Lane<'_> {
        Lane {
            handle: self.handle,
            lane: self.lane,
        }
    }

    fn checked_entry(&self, row: slatedb::KeyValue) -> Result<CheckedEntry> {
        self.lane().checked_entry(row, self.progress)
    }

    /// Whether the scan may accept `owner`, before its record is read.
    fn contains(&self, owner: IndexEntityId) -> bool {
        let member = match self.membership {
            Membership::Borrowed(bitmaps) => {
                bitmaps.iter().all(|bitmap| bitmap.contains(owner.get()))
            }
            Membership::Owned(bitmaps) => bitmaps.iter().all(|bitmap| bitmap.contains(owner.get())),
        };
        member && !self.state.held.iter().any(|held| held.exclude(owner))
    }

    /// The owners, in order, whose records pass every check. Each equality that
    /// rejects a record reads on in its lane; see [`HeldRows`].
    ///
    /// Records are read in ID order, the order they are stored in, split into
    /// as many concurrent reads as [`PARALLEL_INDEX_READS`] and the request's
    /// free [`SharedIndexReads`] allow.
    ///
    /// [`PARALLEL_INDEX_READS`]: query_resources::shared_reads::PARALLEL_INDEX_READS
    /// [`SharedIndexReads`]: query_resources::shared_reads::SharedIndexReads
    async fn verify(
        &mut self,
        entries: &[(IndexEntityId, &CanonicalRangeValue)],
    ) -> Result<Vec<u64>> {
        let (reader, scope, progress) = (self.reader, self.handle.scope(), self.progress);
        let (definition, direction, query, residual) =
            (self.definition, self.direction, self.query, self.residual);
        let parallel = query_resources::shared_reads::PARALLEL_INDEX_READS
            .get()
            .min(entries.len());
        let extra = progress
            .shared_reads()
            .filter(|_| parallel > 1)
            .map(|reads| reads.take(parallel - 1));
        let reads = 1 + extra.as_ref().map_or(0, |extra| extra.taken);
        let mut by_id = (0..entries.len()).collect::<Vec<_>>();
        by_id.sort_unstable_by_key(|&position| entries[position].0);
        let checks =
            futures::future::try_join_all(by_id.chunks(entries.len().div_ceil(reads)).map(
                |run| async move {
                    let keys = run
                        .iter()
                        .map(|&position| {
                            authoritative_property_key(
                                scope,
                                IndexEntity {
                                    kind: definition.element_kind(),
                                    id: entries[position].0,
                                },
                            )
                        })
                        .collect::<Vec<_>>();
                    progress.checkpoint()?;
                    progress.authoritative_reads(keys.len());
                    let records = match keys.as_slice() {
                        [key] => vec![reader.get(key).await?],
                        keys => reader.multi_get(keys).await?,
                    };
                    let _memory = progress
                        .budget()
                        .map(|budget| {
                            budget.reserve(records.iter().flatten().map(Bytes::len).sum())
                        })
                        .transpose()?;
                    run.iter()
                        .zip(&records)
                        .map(|(&position, record)| {
                            authoritative_range_matches(
                                definition,
                                record.as_ref(),
                                direction,
                                entries[position].1,
                                query,
                                residual,
                                progress,
                            )
                            .map(|check| (position, check))
                        })
                        .collect::<Result<Vec<_>>>()
                },
            ))
            .await?;
        drop(extra);
        let mut checks = checks.into_iter().flatten().collect::<Vec<_>>();
        checks.sort_unstable_by_key(|(position, _)| *position);
        self.state.records += entries.len();
        let mut accepted = Vec::new();
        for (position, check) in checks {
            let RecordCheck::Rejected { unequal } = check else {
                accepted.push(entries[position].0.get());
                continue;
            };
            progress.stale_candidate();
            for position in unequal {
                self.state.held[position]
                    .pay_for_rejected_record(reader, progress)
                    .await?;
            }
        }
        self.state.accepted += accepted.len();
        Ok(accepted)
    }

    /// The accepted owners among the next of `entries` whose records are read
    /// together, or `None` once `entries` ends. The caller takes at most
    /// `demand` more rows, or an unknown number.
    ///
    /// [`CheckState::records_together`] says how many records that is. For an
    /// unknown demand it is fewer when they are far apart: past the first,
    /// which the caller may need alone, at most as many entries are read as
    /// before it, and at most [`RECORDS_TOGETHER`]. The request's memory
    /// budget admits entries whose records are read together.
    async fn next_accepted(
        &mut self,
        entries: &mut OrderedEntries,
        demand: Option<NonZeroUsize>,
    ) -> Result<Option<Vec<u64>>> {
        let together = self.state.records_together(demand);
        let mut memory = self
            .progress
            .budget()
            .filter(|_| together > 1)
            .map(|budget| budget.reserve(0))
            .transpose()?;
        let mut batch = Vec::new();
        let mut last = usize::MAX;
        while batch.len() < together && self.state.entries < last {
            let Some(entry) = entries
                .next(self.reader, self.lane(), self.progress)
                .await?
            else {
                break;
            };
            self.state.entries += 1;
            if !self.contains(entry.owner) {
                continue;
            }
            if batch.is_empty() && demand.is_none() {
                last = self.state.entries + self.state.entries.min(RECORDS_TOGETHER);
            }
            memory
                .as_mut()
                .map(|memory| {
                    memory.resize(
                        memory.bytes() + size_of::<CheckedEntry>() + entry.value.encoded().len(),
                    )
                })
                .transpose()?;
            batch.push(entry);
        }
        if batch.is_empty() {
            return Ok(None);
        }
        let batch = batch
            .iter()
            .map(|entry| (entry.owner, &entry.value))
            .collect::<Vec<_>>();
        self.verify(&batch).await.map(Some)
    }

    /// Resolve a whole tie group atomically. Never publish the provisional prefix
    /// before deciding whether discarded candidates require a forward rescan.
    async fn resolve_group(
        &mut self,
        value: &CanonicalRangeValue,
        retained: &VecDeque<IndexEntityId>,
        discarded: bool,
        needed: usize,
    ) -> Result<Vec<u64>> {
        let mut provisional = Vec::new();
        for owner in retained.iter().rev().copied() {
            if !self.verify(&[(owner, value)]).await?.is_empty() {
                provisional.push(owner.get());
            } else if discarded {
                // Drop all provisional state before recovery; this avoids duplicate
                // results and keeps temporary retained state proportional to needed.
                provisional.clear();
                self.progress.checkpoint()?;
                self.progress.fallback_scan();
                let prefix = IndexKey::data_prefix(
                    self.handle.scope(),
                    ScopedKey::secondary_lane_prefix(
                        self.handle.index_id(),
                        self.handle.generation(),
                        self.lane,
                    ),
                );
                let bounds = (
                    Bound::Included(value.entity_key_suffix(u64::MIN)),
                    Bound::Included(value.entity_key_suffix(u64::MAX)),
                );
                let mut rows = self.reader.scan_prefix(prefix, bounds).await?;
                loop {
                    self.progress.checkpoint()?;
                    let Some(row) = rows.next().await? else {
                        break;
                    };
                    let entry = self.checked_entry(row)?;
                    if &entry.value != value {
                        return Err(corruption("secondary tie recovery escaped its exact value"));
                    }
                    if self.contains(entry.owner)
                        && !self
                            .verify(&[(entry.owner, &entry.value)])
                            .await?
                            .is_empty()
                    {
                        provisional.push(entry.owner.get());
                        if provisional.len() == needed {
                            break;
                        }
                    }
                }
                return Ok(provisional);
            }
        }
        Ok(provisional)
    }
}

/// Serve an ordered range without changing its physical lane or persisted data.
/// Reverse scans retain at most the remaining result count in each tie group,
/// or, beside an equality, at most [`HELD_TIES`] entries of one.
/// The count bounds accepted rows, never the number of scanned physical entries.
/// A row is accepted only when it is in every `membership` set and every
/// `residual` admits its authoritative record.
///
/// A [raced](ResidualRange::raced) residual's own index is first read in
/// step with the driver until one ends (see [`DriverRows::race`]), so an
/// unlimited scan reads the records of its smaller range. A limited scan
/// stops at its limit, so callers race nothing then.
///
/// An equality residual [with a lane](ResidualEquality::skipping_rows_of) has
/// that lane read on by [`LANE_ROWS_PER_REJECTED_RECORD`] rows for each record
/// it rejects. Once the whole lane is read, rows it holds are skipped without
/// reading their records. So however wide the range, the records read of rows
/// the lane holds are at most its row count over that constant, plus one, and
/// those read [together](CheckState::records_together) with the last of them.
///
/// [`LANE_ROWS_PER_REJECTED_RECORD`]: super::equality_lane::LANE_ROWS_PER_REJECTED_RECORD
#[allow(clippy::too_many_arguments)]
pub(crate) async fn scan_active_range_generation_ordered(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    query: Option<&SecondaryRangeQuery>,
    iteration: RangeScanIteration,
    limit: Option<usize>,
    membership: &[&roaring::RoaringTreemap],
    residual: &[ResidualCheck],
    progress: &dyn ExactRangeScanProgress,
) -> Result<Vec<u64>> {
    progress.checkpoint()?;
    let Some(definition) = handle.secondary_definition() else {
        return Err(corruption(
            "secondary range serving received a non-secondary Active handle",
        ));
    };
    if !matches!(
        definition,
        ValidatedSecondaryIndexDefinition::NodeRange { .. }
            | ValidatedSecondaryIndexDefinition::EdgeRange { .. }
    ) {
        return Err(corruption(
            "secondary range serving received an equality definition",
        ));
    }
    let direction = match definition.direction() {
        RangeIndexDirection::Asc => StorageRangeIndexDirection::Asc,
        RangeIndexDirection::Desc => StorageRangeIndexDirection::Desc,
    };
    let bounds = match query {
        Some(query) => {
            let Some(bounds) = secondary_range_scan_bounds(direction, query)? else {
                return Ok(Vec::new());
            };
            bounds
        }
        None => (Bound::Unbounded, Bound::Unbounded),
    };
    if limit == Some(0) || membership.iter().any(|bitmap| bitmap.is_empty()) {
        return Ok(Vec::new());
    }
    let lane = Lane {
        handle,
        lane: definition_lane(definition),
    };
    progress.checkpoint()?;
    let mut rows = DriverRows::open(reader, lane, bounds, iteration, residual).await?;
    let raced = rows.race(reader, lane, residual, progress).await?;
    if raced.as_ref().is_some_and(|raced| raced.is_empty()) {
        return Ok(Vec::new());
    }
    let membership = membership
        .iter()
        .copied()
        .chain(raced.as_deref())
        .collect::<Vec<_>>();
    let mut state = CheckState::new(residual);
    let mut scan = RangeScan {
        reader,
        handle,
        definition,
        direction,
        lane: lane.lane,
        query,
        residual,
        state: &mut state,
        membership: Membership::Borrowed(&membership),
        progress,
    };
    let mut accepted = Vec::new();
    let maximum = limit.unwrap_or(usize::MAX);
    // Beside an equality, reverse ties are read a group at a time as well, so
    // records of several groups are read together.
    if iteration == RangeScanIteration::Forward || scan.state.beside_equality {
        let mut entries = OrderedEntries::new(rows, iteration);
        while let Some(demand) = NonZeroUsize::new(maximum - accepted.len()) {
            let Some(owners) = scan.next_accepted(&mut entries, Some(demand)).await? else {
                break;
            };
            accepted.extend(owners);
        }
        return Ok(accepted);
    }
    let mut group_value = None;
    let mut retained = VecDeque::new();
    let mut discarded = false;
    loop {
        // Check before each storage read, including long runs of non-members.
        progress.checkpoint()?;
        let Some(entry) = rows.next(reader, lane, progress).await? else {
            break;
        };
        match group_value.as_ref() {
            Some(value) if value != &entry.value => {
                accepted.extend(
                    scan.resolve_group(value, &retained, discarded, maximum - accepted.len())
                        .await?,
                );
                retained.clear();
                discarded = false;
                if accepted.len() == maximum {
                    return Ok(accepted);
                }
            }
            _ => {}
        }
        group_value = Some(entry.value);
        if scan.contains(entry.owner) {
            let needed = maximum - accepted.len();
            // Evict before pushing to keep the retained count bounded by needed.
            if retained.len() == needed {
                retained.pop_front();
                discarded = true;
            }
            retained.push_back(entry.owner);
            progress.retained_ids(retained.len());
        }
    }
    if let Some(value) = group_value {
        accepted.extend(
            scan.resolve_group(&value, &retained, discarded, maximum - accepted.len())
                .await?,
        );
    }
    Ok(accepted)
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct RangeScanCounters {
    pub entries: std::sync::atomic::AtomicUsize,
    pub reads: std::sync::atomic::AtomicUsize,
    pub decodes: std::sync::atomic::AtomicUsize,
    pub stale: std::sync::atomic::AtomicUsize,
    pub fallbacks: std::sync::atomic::AtomicUsize,
    pub peak: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
impl ExactRangeScanProgress for RangeScanCounters {
    fn checkpoint(&self) -> Result<()> {
        Ok(())
    }
    fn entry_visited(&self) {
        self.entries
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    fn authoritative_reads(&self, records: usize) {
        self.reads
            .fetch_add(records, std::sync::atomic::Ordering::Relaxed);
    }
    fn authoritative_decode(&self) {
        self.decodes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    fn stale_candidate(&self) {
        self.stale
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    fn fallback_scan(&self) {
        self.fallbacks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    fn retained_ids(&self, count: usize) {
        self.peak
            .fetch_max(count, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Resumable ordered serving for consumers whose accepted-row demand is not
/// known in advance (for example a filter). Reverse iteration prepares one tie
/// group's identifiers to retain ascending entity-ID ties, then verifies only
/// the owners actually requested, or a bounded number ahead of them beside an
/// equality no index holds. It never reopens a growing prefix scan: a wide
/// range beside an equality is opened again once, after its last entry read.
pub(crate) struct OrderedRangeCursor {
    handle: ActiveIndexHandle,
    query: Option<SecondaryRangeQuery>,
    entries: OrderedEntries,
    /// Whether the first [`Self::next`] still has to race a residual's index.
    race: bool,
    membership: Vec<bitmap::Bitmap>,
    residual: Vec<ResidualCheck>,
    state: CheckState,
    /// Accepted rows of the last records read, not yet returned.
    accepted: VecDeque<u64>,
}

impl OrderedRangeCursor {
    pub(crate) fn with_membership(mut self, membership: Vec<bitmap::Bitmap>) -> Self {
        if membership.iter().any(|bitmap| bitmap.is_empty()) {
            self.entries.end();
        }
        self.membership = membership;
        self
    }

    pub(crate) fn into_membership(self) -> Vec<bitmap::Bitmap> {
        self.membership
    }

    /// Accept only rows every `residual` admits, checked on the record read
    /// that verifies each scanned entry. The first [`Self::next`] races the
    /// [raced](ResidualRange::raced) ranges, as
    /// [`scan_active_range_generation_ordered`] does, and equalities with a
    /// lane skip the rows it holds as they do there.
    ///
    /// `reader` must be the one given to every [`Self::next`], and show the
    /// same data at the first of them: that one may still open scans, and rows
    /// written in between could then be served in part. Rows written after it
    /// are not served, except beside an equality no index holds: any `next`
    /// may then open a scan, so `reader` must show the same data at all of
    /// them. Once `next` has failed, the rest of the range is lost, so the
    /// cursor must not be asked for more.
    pub(crate) async fn open(
        reader: &(impl DbReadOps + Sync),
        handle: ActiveIndexHandle,
        query: Option<SecondaryRangeQuery>,
        iteration: RangeScanIteration,
        residual: Vec<ResidualCheck>,
    ) -> Result<Self> {
        let Some(definition) = handle.secondary_definition() else {
            return Err(corruption(
                "range cursor received a non-secondary Active handle",
            ));
        };
        if !matches!(
            definition,
            ValidatedSecondaryIndexDefinition::NodeRange { .. }
                | ValidatedSecondaryIndexDefinition::EdgeRange { .. }
        ) {
            return Err(corruption("range cursor received an equality definition"));
        }
        let direction = match definition.direction() {
            RangeIndexDirection::Asc => StorageRangeIndexDirection::Asc,
            RangeIndexDirection::Desc => StorageRangeIndexDirection::Desc,
        };
        let bounds = match &query {
            Some(query) => secondary_range_scan_bounds(direction, query)?,
            None => Some((Bound::Unbounded, Bound::Unbounded)),
        };
        let lane = Lane {
            handle: &handle,
            lane: definition_lane(definition),
        };
        let rows = match bounds {
            None => DriverRows::default(),
            Some(bounds) => DriverRows::open(reader, lane, bounds, iteration, &residual).await?,
        };
        Ok(Self {
            handle,
            query,
            entries: OrderedEntries::new(rows, iteration),
            race: residual.iter().any(
                |residual| matches!(residual, ResidualCheck::Range(range) if range.index.is_some()),
            ),
            membership: Vec::new(),
            state: CheckState::new(&residual),
            residual,
            accepted: VecDeque::new(),
        })
    }

    /// The next accepted row, for a consumer that takes at most `demand` more
    /// rows, this one included, or an unknown number. A known demand is never
    /// read past; for an unknown one, a scan with an equality check may have
    /// read ahead.
    pub(crate) async fn next(
        &mut self,
        reader: &(impl DbReadOps + Sync),
        demand: Option<NonZeroUsize>,
        progress: &dyn ExactRangeScanProgress,
    ) -> Result<Option<u64>> {
        if let Some(owner) = self.accepted.pop_front() {
            return Ok(Some(owner));
        }
        let definition = self
            .handle
            .secondary_definition()
            .expect("range definition validated on open");
        let lane = Lane {
            handle: &self.handle,
            lane: definition_lane(definition),
        };
        if std::mem::take(&mut self.race) {
            // The set of the raced index that ended first is one more
            // membership; an empty one ends the scan.
            let raced = self
                .entries
                .rows
                .race(reader, lane, &self.residual, progress)
                .await?;
            if raced.as_ref().is_some_and(|raced| raced.is_empty()) {
                self.entries.end();
            }
            self.membership.extend(raced);
        }
        let direction = match definition.direction() {
            RangeIndexDirection::Asc => StorageRangeIndexDirection::Asc,
            RangeIndexDirection::Desc => StorageRangeIndexDirection::Desc,
        };
        let mut scan = RangeScan {
            reader,
            handle: &self.handle,
            definition,
            direction,
            lane: lane.lane,
            query: self.query.as_ref(),
            residual: &self.residual,
            state: &mut self.state,
            membership: Membership::Owned(&self.membership),
            progress,
        };
        while let Some(owners) = scan.next_accepted(&mut self.entries, demand).await? {
            self.accepted.extend(owners);
            if let Some(owner) = self.accepted.pop_front() {
                return Ok(Some(owner));
            }
        }
        Ok(None)
    }
}
