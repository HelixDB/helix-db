//! Ordered range serving over one request read view.

use std::collections::VecDeque;

use helix_planner::ir::RangeScanIteration;

use super::*;

/// Request-local cancellation and observation boundary. Never retains a DB.
pub(crate) trait ExactRangeScanProgress: Sync {
    fn checkpoint(&self) -> Result<()>;
    fn entry_visited(&self) {}
    fn authoritative_read(&self) {}
    fn authoritative_decode(&self) {}
    fn stale_candidate(&self) {}
    fn fallback_scan(&self) {}
    fn retained_ids(&self, _count: usize) {}
    /// The request's memory budget, which admits what a scan buffers.
    fn budget(&self) -> Option<&query_resources::Budget> {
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

    /// This lane's entries within `bounds`, in `order`.
    async fn scan(
        self,
        reader: &(impl DbReadOps + Sync),
        bounds: (Bound<Bytes>, Bound<Bytes>),
        order: slatedb::IterationOrder,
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
            .scan_prefix_with_options(
                prefix,
                bounds,
                &slatedb::config::ScanOptions::default().with_order(order),
            )
            .await?)
    }
}

/// The bytes of driver entries a [race](DriverRows::race) buffers before it
/// stops, so a buffer is larger by at most one entry.
///
/// That is some 17,000 integer entries, or 4,000 of 200-byte strings; a race
/// that stops within them reads the driver once. Reading the rest again made
/// counts over larger in-memory ranges take up to 1.4 times as long as an
/// unbounded buffer did; a buffer of 4 MiB saved 6% of that.
const RACE_BUFFER_BYTES: usize = 1024 * 1024;

/// An open scan of a driver range, with what opened it, so that a
/// [race](DriverRows::race) can open the rest of it again.
struct DriverScan {
    bounds: (Bound<Bytes>, Bound<Bytes>),
    order: slatedb::IterationOrder,
    rows: slatedb::DbIterator,
}

impl DriverScan {
    async fn open(
        lane: Lane<'_>,
        reader: &(impl DbReadOps + Sync),
        bounds: (Bound<Bytes>, Bound<Bytes>),
        order: slatedb::IterationOrder,
    ) -> Result<Self> {
        Ok(Self {
            rows: lane.scan(reader, bounds.clone(), order).await?,
            bounds,
            order,
        })
    }
}

/// A driver range's index entries: those a [race](Self::race) buffered,
/// then the rest of its scan.
struct DriverRows {
    buffered: VecDeque<CheckedEntry>,
    /// Admits `buffered` until it drains.
    memory: Option<query_resources::Reservation>,
    live: Option<DriverScan>,
}

impl DriverRows {
    fn new(live: Option<DriverScan>) -> Self {
        Self {
            buffered: VecDeque::new(),
            memory: None,
            live,
        }
    }

    /// Yield no further entry.
    fn end(&mut self) {
        *self = Self::new(None);
    }

    async fn next(
        &mut self,
        lane: Lane<'_>,
        progress: &dyn ExactRangeScanProgress,
    ) -> Result<Option<CheckedEntry>> {
        let Some(entry) = self.buffered.pop_front() else {
            let Some(scan) = &mut self.live else {
                return Ok(None);
            };
            let Some(row) = scan.rows.next().await? else {
                self.live = None;
                return Ok(None);
            };
            return lane.checked_entry(row, progress).map(Some);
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
    /// again. So however many entries it reads, a race reads none more than
    /// twice, and holds that buffer and one bitmap of owners per raced range.
    ///
    /// `reader` must still show what it did when the driver's scan was opened.
    /// It may change once this returns: no scan is opened later, not even when
    /// the buffer drains.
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
        residual: &[ResidualRange],
        progress: &dyn ExactRangeScanProgress,
    ) -> Result<Option<bitmap::Bitmap>> {
        let Some(mut scan) = self.live.take() else {
            return Ok(None);
        };
        let budget = progress.budget();
        let mut raced = Vec::new();
        for residual in residual {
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
                lane.scan(reader, bounds, slatedb::IterationOrder::Ascending)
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
            let Some(row) = scan.rows.next().await? else {
                break None;
            };
            let entry = driver.checked_entry(row, progress)?;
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
            let after = Bound::Excluded(last.value.entity_key_suffix(last.owner.get()));
            let (lower, upper) = scan.bounds.clone();
            let rest = match scan.order {
                slatedb::IterationOrder::Ascending => (after, upper),
                slatedb::IterationOrder::Descending => (lower, after),
            };
            progress.checkpoint()?;
            Some(DriverScan::open(driver, reader, rest, scan.order).await?)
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

/// All phases, including stale-entry recovery, share this exact read view.
struct RangeScan<'a, R> {
    reader: &'a R,
    handle: &'a ActiveIndexHandle,
    definition: &'a ValidatedSecondaryIndexDefinition,
    direction: StorageRangeIndexDirection,
    lane: SecondaryEntryLane,
    query: Option<&'a SecondaryRangeQuery>,
    residual: &'a [ResidualRange],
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

    fn contains(&self, owner: IndexEntityId) -> bool {
        match self.membership {
            Membership::Borrowed(bitmaps) => {
                bitmaps.iter().all(|bitmap| bitmap.contains(owner.get()))
            }
            Membership::Owned(bitmaps) => bitmaps.iter().all(|bitmap| bitmap.contains(owner.get())),
        }
    }

    async fn verify(&self, owner: IndexEntityId, value: &CanonicalRangeValue) -> Result<bool> {
        self.progress.checkpoint()?;
        let matches = authoritative_range_matches(
            self.reader,
            self.handle.scope(),
            self.definition,
            owner,
            self.direction,
            value,
            self.query,
            self.residual,
            self.progress,
        )
        .await?;
        if !matches {
            self.progress.stale_candidate();
        }
        Ok(matches)
    }

    /// Resolve a whole tie group atomically. Never publish the provisional prefix
    /// before deciding whether discarded candidates require a forward rescan.
    async fn resolve_group(
        &self,
        value: &CanonicalRangeValue,
        retained: &VecDeque<IndexEntityId>,
        discarded: bool,
        needed: usize,
    ) -> Result<Vec<u64>> {
        let mut provisional = Vec::new();
        for owner in retained.iter().rev().copied() {
            if self.verify(owner, value).await? {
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
                    if self.contains(entry.owner) && self.verify(entry.owner, &entry.value).await? {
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
/// Reverse scans retain at most the remaining result count in each tie group.
/// The count bounds accepted rows, never the number of scanned physical entries.
/// A row is accepted only when it is in every `membership` set and every
/// `residual` admits its authoritative record.
///
/// A [raced](ResidualRange::raced) residual's own index is first read in
/// step with the driver until one ends (see [`DriverRows::race`]), so an
/// unlimited scan reads the records of its smaller range. A limited scan
/// stops at its limit, so callers race nothing then.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn scan_active_range_generation_ordered(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    query: Option<&SecondaryRangeQuery>,
    iteration: RangeScanIteration,
    limit: Option<usize>,
    membership: &[&roaring::RoaringTreemap],
    residual: &[ResidualRange],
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
    let mut rows = DriverRows::new(Some(
        DriverScan::open(
            lane,
            reader,
            bounds,
            match iteration {
                RangeScanIteration::Forward => slatedb::IterationOrder::Ascending,
                RangeScanIteration::Reverse => slatedb::IterationOrder::Descending,
            },
        )
        .await?,
    ));
    let raced = rows.race(reader, lane, residual, progress).await?;
    if raced.as_ref().is_some_and(|raced| raced.is_empty()) {
        return Ok(Vec::new());
    }
    let membership = membership
        .iter()
        .copied()
        .chain(raced.as_deref())
        .collect::<Vec<_>>();
    let scan = RangeScan {
        reader,
        handle,
        definition,
        direction,
        lane: lane.lane,
        query,
        residual,
        membership: Membership::Borrowed(&membership),
        progress,
    };
    let mut accepted = Vec::new();
    let mut group_value = None;
    let mut retained = VecDeque::new();
    let mut discarded = false;
    let maximum = limit.unwrap_or(usize::MAX);
    loop {
        // Check before each storage read, including long runs of non-members.
        progress.checkpoint()?;
        let Some(entry) = rows.next(lane, progress).await? else {
            break;
        };
        if iteration == RangeScanIteration::Forward {
            if scan.contains(entry.owner) && scan.verify(entry.owner, &entry.value).await? {
                accepted.push(entry.owner.get());
                if accepted.len() == maximum {
                    break;
                }
            }
            continue;
        }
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
    fn authoritative_read(&self) {
        self.reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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
/// the owners actually requested. It never reopens a growing prefix scan.
pub(crate) struct OrderedRangeCursor {
    handle: ActiveIndexHandle,
    query: Option<SecondaryRangeQuery>,
    iteration: RangeScanIteration,
    rows: DriverRows,
    /// Whether the first [`Self::next`] still has to race a residual's index.
    race: bool,
    pending: Vec<CheckedEntry>,
    lookahead: Option<CheckedEntry>,
    membership: Vec<bitmap::Bitmap>,
    residual: Vec<ResidualRange>,
}

impl OrderedRangeCursor {
    pub(crate) fn with_membership(mut self, membership: Vec<bitmap::Bitmap>) -> Self {
        if membership.iter().any(|bitmap| bitmap.is_empty()) {
            self.rows.end();
            self.pending.clear();
            self.lookahead = None;
        }
        self.membership = membership;
        self
    }

    /// Accept only rows every `residual` admits, checked on the record read
    /// that verifies each scanned entry. The first [`Self::next`] races the
    /// [raced](ResidualRange::raced) ones, as
    /// [`scan_active_range_generation_ordered`] does.
    pub(crate) fn with_residual(mut self, residual: Vec<ResidualRange>) -> Self {
        self.race = residual.iter().any(|residual| residual.index.is_some());
        self.residual = residual;
        self
    }

    /// `reader` must be the one given to every [`Self::next`], and show the
    /// same data at the first of them: that one may still open scans, and rows
    /// written in between could then be served in part. Rows written after it
    /// are not served. Once `next` has failed, the rest of the range is lost,
    /// so the cursor must not be asked for more.
    pub(crate) async fn open(
        reader: &(impl DbReadOps + Sync),
        handle: ActiveIndexHandle,
        query: Option<SecondaryRangeQuery>,
        iteration: RangeScanIteration,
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
        let rows = match bounds {
            None => None,
            Some(bounds) => Some(
                DriverScan::open(
                    Lane {
                        handle: &handle,
                        lane: definition_lane(definition),
                    },
                    reader,
                    bounds,
                    match iteration {
                        RangeScanIteration::Forward => slatedb::IterationOrder::Ascending,
                        RangeScanIteration::Reverse => slatedb::IterationOrder::Descending,
                    },
                )
                .await?,
            ),
        };
        Ok(Self {
            handle,
            query,
            iteration,
            rows: DriverRows::new(rows),
            race: false,
            pending: Vec::new(),
            lookahead: None,
            membership: Vec::new(),
            residual: Vec::new(),
        })
    }

    pub(crate) async fn next(
        &mut self,
        reader: &(impl DbReadOps + Sync),
        progress: &dyn ExactRangeScanProgress,
    ) -> Result<Option<u64>> {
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
                .rows
                .race(reader, lane, &self.residual, progress)
                .await?;
            if raced.as_ref().is_some_and(|raced| raced.is_empty()) {
                self.rows.end();
            }
            self.membership.extend(raced);
        }
        let direction = match definition.direction() {
            RangeIndexDirection::Asc => StorageRangeIndexDirection::Asc,
            RangeIndexDirection::Desc => StorageRangeIndexDirection::Desc,
        };
        let scan = RangeScan {
            reader,
            handle: &self.handle,
            definition,
            direction,
            lane: lane.lane,
            query: self.query.as_ref(),
            residual: &self.residual,
            membership: Membership::Owned(&self.membership),
            progress,
        };
        loop {
            progress.checkpoint()?;
            if let Some(entry) = self.pending.pop() {
                if scan.contains(entry.owner) && scan.verify(entry.owner, &entry.value).await? {
                    return Ok(Some(entry.owner.get()));
                }
                continue;
            }
            let first = match self.lookahead.take() {
                Some(entry) => entry,
                None => {
                    let Some(entry) = self.rows.next(lane, progress).await? else {
                        return Ok(None);
                    };
                    entry
                }
            };
            if self.iteration == RangeScanIteration::Forward {
                if scan.contains(first.owner) && scan.verify(first.owner, &first.value).await? {
                    return Ok(Some(first.owner.get()));
                }
                continue;
            }
            self.pending.push(first);
            loop {
                progress.checkpoint()?;
                let Some(entry) = self.rows.next(lane, progress).await? else {
                    break;
                };
                if self.pending[0].value != entry.value {
                    self.lookahead = Some(entry);
                    break;
                }
                self.pending.push(entry);
                progress.retained_ids(self.pending.len());
            }
        }
    }
}
