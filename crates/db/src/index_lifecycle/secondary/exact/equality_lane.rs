//! One Active equality generation's lane, read entry by entry: in one pass for
//! every row it holds, or a few entries at a time beside a range scan that
//! checks the property on its records.
use super::ordered::Fetch;
use super::*;

/// The lane of one Active equality generation, in the storage format of the
/// view it is read from.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct EqualityLane {
    pub(crate) handle: ActiveIndexHandle,
    pub(crate) compatibility: ReaderStorageCompatibility,
}

/// How the lane rows a [`LaneScan`] reads name the entities they hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LaneLayout {
    /// One bitmap of entities per value.
    Bitmaps,
    /// One entry per entity: unique owners, and the deployed V3 entries a
    /// legacy reader still unions with the bitmaps.
    Entries,
}

/// Rows of a lane a range scan reads one block at a time before it opens the
/// rest again, to be [read ahead](Fetch::Ahead).
///
/// With cached blocks, reading ahead only costs time: from the first row, a
/// query for one row that the equality rejects takes a third longer, and one
/// over 20 rows takes 5% longer if the lane is opened again after 256. After
/// 512, none takes more than about 2% longer.
///
/// With no block cached, and 15 ms and 100 MB/s per object read, counting
/// 4,000 of 20,000 rows takes 3 to 6% longer than reading ahead from the first
/// row. Where each row has a value of its own, it takes less than half as long
/// as never reading ahead. A range that rejects fewer than 32 records gains
/// nothing.
const LANE_ROWS_BEFORE_READ_AHEAD: usize = 512;

/// One pass over every entity an [`EqualityLane`] holds: one storage scan,
/// opened once more when its [`Fetch`] says so, and one more for a reader that
/// still unions deployed V3 entries.
pub(super) struct LaneScan {
    lane: EqualityLane,
    layout: LaneLayout,
    fetch: Fetch,
    rows: slatedb::DbIterator,
}

impl LaneScan {
    async fn open(
        reader: &(impl DbReadOps + Sync),
        lane: EqualityLane,
        fetch: Fetch,
        budget: Option<&query_resources::Budget>,
    ) -> Result<Self> {
        let Some(
            definition @ (ValidatedSecondaryIndexDefinition::NodeEquality { .. }
            | ValidatedSecondaryIndexDefinition::EdgeEquality { .. }),
        ) = lane.handle.secondary_definition()
        else {
            return Err(corruption(
                "unindexed label rows require an Active equality definition",
            ));
        };
        let layout = if definition_uses_equality_bitmap(definition) {
            LaneLayout::Bitmaps
        } else {
            LaneLayout::Entries
        };
        let rows = Self::rows(
            reader,
            &lane.handle,
            definition,
            layout,
            None,
            &fetch,
            budget,
        )
        .await?;
        Ok(Self {
            lane,
            layout,
            fetch,
            rows,
        })
    }

    /// The rows of one layout, or those behind the key `after` of one.
    async fn rows(
        reader: &(impl DbReadOps + Sync),
        handle: &ActiveIndexHandle,
        definition: &ValidatedSecondaryIndexDefinition,
        layout: LaneLayout,
        after: Option<Bytes>,
        fetch: &Fetch,
        budget: Option<&query_resources::Budget>,
    ) -> Result<slatedb::DbIterator> {
        #[cfg(any(test, feature = "bench-internals"))]
        record(ReadKind::Scan);
        if let Some(budget) = budget {
            budget.record_reads(query_resources::StorageReadUsage {
                scans: 1,
                ..Default::default()
            });
        }
        let prefix = IndexKey::data_prefix(
            handle.scope(),
            match layout {
                LaneLayout::Bitmaps => ScopedKey::secondary_equality_bitmap_prefix(
                    handle.index_id(),
                    handle.generation(),
                    definition.element_kind(),
                ),
                LaneLayout::Entries => ScopedKey::secondary_lane_prefix(
                    handle.index_id(),
                    handle.generation(),
                    definition_lane(definition),
                ),
            },
        );
        let start = after.map_or(Bound::Unbounded, |key| {
            Bound::Excluded(key.slice(prefix.len()..))
        });
        Ok(reader
            .scan_prefix_with_options(&prefix, (start, Bound::Unbounded), &fetch.options())
            .await?)
    }

    /// Add the entities of the lane's next row to `held`, or answer `false`
    /// once every row has been read. `deadline` is checked before every row
    /// read.
    async fn advance(
        &mut self,
        reader: &(impl DbReadOps + Sync),
        held: &mut bitmap::Builder,
        budget: Option<&query_resources::Budget>,
        deadline: &(impl Fn() -> Result<()> + Sync),
    ) -> Result<bool> {
        let handle = &self.lane.handle;
        let definition = handle
            .secondary_definition()
            .expect("the lane's definition was validated when its scan opened");
        deadline()?;
        let mut row = self.rows.next().await?;
        if row.is_none()
            && self.layout == LaneLayout::Bitmaps
            && self.lane.compatibility == ReaderStorageCompatibility::LegacyEqualityUnion
        {
            self.layout = LaneLayout::Entries;
            self.rows = Self::rows(
                reader,
                handle,
                definition,
                self.layout,
                None,
                &self.fetch,
                budget,
            )
            .await?;
            deadline()?;
            row = self.rows.next().await?;
        }
        let Some(row) = row else {
            return Ok(false);
        };
        self.fetch.entry_read();
        if self.fetch.wide() {
            deadline()?;
            self.fetch = Fetch::Ahead;
            self.rows = Self::rows(
                reader,
                handle,
                definition,
                self.layout,
                Some(row.key.clone()),
                &self.fetch,
                budget,
            )
            .await?;
        }
        let IndexKey::Data { kind, .. } = IndexKey::parse_from_slice(handle.scope(), &row.key)?
        else {
            return Err(corruption("equality lane prefix yielded another key kind"));
        };
        match (self.layout, kind) {
            (LaneLayout::Bitmaps, ScopedKey::SecondaryEqualityBitmap(key)) => {
                if key.index_id != handle.index_id() || key.generation != handle.generation() {
                    return Err(corruption(
                        "equality bitmap lane prefix yielded another generation",
                    ));
                }
                let _raw = budget
                    .map(|budget| budget.reserve(row.value.len()))
                    .transpose()?;
                held.union(bitmap::Bitmap::decode(&row.value, budget)?)?;
            }
            (LaneLayout::Entries, ScopedKey::SecondaryEntry(entry)) => {
                let owner = decode_secondary_entry_value(
                    handle.index_id(),
                    handle.generation(),
                    definition_lane(definition),
                    &row.value,
                )?;
                if entry
                    .entity_id()
                    .is_some_and(|key_owner| key_owner != owner)
                {
                    return Err(corruption("equality entry key and value owners disagree"));
                }
                held.insert(owner.get())?;
            }
            (LaneLayout::Bitmaps | LaneLayout::Entries, _) => {
                return Err(corruption("equality lane prefix yielded another key kind"));
            }
        }
        Ok(true)
    }
}

/// Every entity `lane` holds, in one pass, checking `deadline` before every
/// row it reads.
pub(crate) async fn equality_lane_rows(
    reader: &(impl DbReadOps + Sync),
    lane: EqualityLane,
    deadline: &(impl Fn() -> Result<()> + Sync),
) -> Result<roaring::RoaringTreemap> {
    let mut held = bitmap::Builder::new(None)?;
    let mut scan = LaneScan::open(reader, lane, Fetch::Ahead, None).await?;
    while scan.advance(reader, &mut held, None, deadline).await? {}
    Ok(held.finish().into_unbudgeted())
}

/// Lane rows [`HeldRows`] reads for each record its equality rejected.
///
/// It bounds the waste on both sides. A scan reads at most this many lane rows
/// per rejected record, so a narrow range beside a large lane never pays for
/// the whole lane. A lane of `n` rows is read whole after `n / 16 + 1`
/// rejected records, so however wide the range, a scan reads no more records
/// than that of rows the lane holds, besides those read together with the
/// last of them.
///
/// Measured over 20,000 rows, against reading the label and the whole lane up
/// front. With cached blocks, 16 keeps every range within about 1.25 times of
/// it, where 8 costs up to 1.4 times and 4 up to 1.7 times when every row has
/// a value of its own. 32 gains a tenth there and doubles the cost of a range
/// of 100 rows, which 16 answers in a tenth of the time. With no block cached,
/// and 15 ms and 100 MB/s per object read, 16 costs up to 3.3 times when every
/// row has a value of its own: each rejected record is a storage read, and one
/// read ahead fetches hundreds of lane rows. A range of 100 rows still takes a
/// seventh less there. Reading many matching records costs more too; see
/// [`RECORDS_TOGETHER`].
///
/// [`RECORDS_TOGETHER`]: super::ordered::RECORDS_TOGETHER
pub(super) const LANE_ROWS_PER_REJECTED_RECORD: usize = 16;

/// The rows a [`ResidualEquality`] cannot admit, learnt from its property's
/// equality lane while a range scan checks it on the records it reads.
///
/// A row the lane holds has a value the index can encode, and a residual
/// equality's value is never one, so the scan can drop that row without
/// reading its record. The lane is read only as records are wasted: each
/// record the equality rejects pays for
/// [`LANE_ROWS_PER_REJECTED_RECORD`] more of its rows. Only once every row of
/// the lane has been read does it exclude any.
///
/// It belongs to one scan: the lane and the scan's records are read from the
/// same view.
pub(super) enum HeldRows {
    /// The check has no Active equality lane, so every row's record is read.
    Unknown,
    /// No record was wasted yet, so the lane has not been opened.
    Unread(EqualityLane),
    /// Part of the lane is read, into a set that excludes nothing yet.
    Reading {
        scan: Box<LaneScan>,
        held: bitmap::Builder,
    },
    /// Every row the lane holds.
    Read(bitmap::Bitmap),
}

impl HeldRows {
    /// The rows `check` cannot admit, none of them known yet.
    pub(super) fn of(check: &ResidualCheck) -> Self {
        match check {
            ResidualCheck::Equality(ResidualEquality {
                lane: Some(lane), ..
            }) => Self::Unread(lane.clone()),
            ResidualCheck::Equality(ResidualEquality { lane: None, .. })
            | ResidualCheck::Range(_) => Self::Unknown,
        }
    }

    /// Whether a record the check rejects may still pay for reading the lane.
    pub(super) fn learning(&self) -> bool {
        match self {
            Self::Unread(_) | Self::Reading { .. } => true,
            Self::Unknown | Self::Read(_) => false,
        }
    }

    /// Whether the check cannot admit `owner`, known without its record.
    pub(super) fn exclude(&self, owner: IndexEntityId) -> bool {
        match self {
            Self::Read(held) => held.contains(owner.get()),
            Self::Unknown | Self::Unread(_) | Self::Reading { .. } => false,
        }
    }

    /// Read the next [`LANE_ROWS_PER_REJECTED_RECORD`] rows of the lane, for
    /// one record the check rejected.
    ///
    /// `progress` is checked before each row and told of it, and its budget
    /// admits the set.
    pub(super) async fn pay_for_rejected_record(
        &mut self,
        reader: &(impl DbReadOps + Sync),
        progress: &dyn ExactRangeScanProgress,
    ) -> Result<()> {
        let budget = progress.budget();
        if let Self::Unread(lane) = self {
            *self = Self::Reading {
                scan: Box::new(
                    LaneScan::open(
                        reader,
                        lane.clone(),
                        Fetch::BlockUntilWide(LANE_ROWS_BEFORE_READ_AHEAD),
                        budget,
                    )
                    .await?,
                ),
                held: bitmap::Builder::new(budget)?,
            };
        }
        let Self::Reading { scan, held } = self else {
            return Ok(());
        };
        for _ in 0..LANE_ROWS_PER_REJECTED_RECORD {
            if !scan
                .advance(reader, held, budget, &|| progress.checkpoint())
                .await?
            {
                let Self::Reading { held, .. } = std::mem::replace(self, Self::Unknown) else {
                    unreachable!("only a lane being read ends");
                };
                *self = Self::Read(held.finish());
                break;
            }
            progress.entry_visited();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
