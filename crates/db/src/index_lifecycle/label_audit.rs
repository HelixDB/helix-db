//! Read-only audit of the label bitmaps that label scans and index builds
//! read in place of the rows.
//!
//! Every node and edge write keeps its label's bitmap in the same
//! transaction as its row, so each bitmap should hold every row carrying its
//! label. A row missing from its bitmap is invisible to label scans and to
//! index builds; a member whose row is gone or carries another label is
//! harmless, since every reader checks the row. [`audit`] compares the two
//! at one snapshot and changes nothing: repairing a bitmap would be a change
//! to stored data.
//!
//! It reads the bitmaps that snapshot's reads and builds read: the hash rows
//! until the label identity copy publishes, the exact rows after
//! ([`super::label_source::label_layout`]). Exact rows hold one label each;
//! a hash row is shared by every label with its hash, so its other labels'
//! rows count as extra there.
//!
//! A [`LabelAuditScan::Full`] audit reads every row, so its time grows with
//! the store. A [`LabelAuditScan::Sampled`] one reads a bounded number of
//! windows of consecutive rows per kind ([`LabelAuditSample`]), so its row
//! reads stay flat however large the store is, and compares exactly those
//! windows: every row a window reads is checked against its bitmap, and only
//! the members inside the windows' id ranges can count as extra. Its labels
//! and their bitmap cardinalities come from the exact label rows, one read
//! per label; a store still on hash rows (whose keys name no label) reports
//! only the labels its windows read.

use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroU64};
use std::ops::RangeInclusive;

use roaring::RoaringTreemap;
use slatedb::{DbReadOps, IterationOrder, KeyValue};

use crate::encoding::indexes::{label, PropertyIndexKey};
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::{DataKey, DataKeyKind};
use crate::encoding::v2::values::property::view;
use crate::error::Result;
use crate::index_lifecycle::repository::LabelRowLayout;
use crate::index_lifecycle::IndexElementKind;

/// How much of a scope's rows an audit reads.
///
/// ```
/// use db::index_lifecycle::LabelAuditScan;
///
/// // An audit reads every row unless asked to sample.
/// assert_eq!(LabelAuditScan::default(), LabelAuditScan::Full);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LabelAuditScan {
    /// Every node and edge row: time and memory grow with the store.
    #[default]
    Full,
    /// Windows of consecutive rows of each kind, bounded in rows and bytes.
    Sampled(LabelAuditSample),
}

/// Where and how much a sampled audit reads of each kind.
///
/// The id range from a kind's first row to its last is cut into
/// [`Self::windows`] equal slices. One window starts in each, at an offset
/// [`Self::seed`] picks, and reads consecutive rows until it has read
/// [`Self::window_rows`] rows or [`Self::window_bytes`] key and value bytes,
/// so an audit reads at most `windows * window_rows` rows of each kind. The
/// same seed reads the same windows of one snapshot; another seed reads
/// others, so successive audits cover different slices.
///
/// ```
/// use std::num::{NonZeroU32, NonZeroU64};
/// use db::index_lifecycle::LabelAuditSample;
///
/// let sample = LabelAuditSample {
///     seed: 7,
///     windows: NonZeroU32::new(4).unwrap(),
///     window_rows: NonZeroU32::new(16).unwrap(),
///     window_bytes: NonZeroU64::new(1 << 20).unwrap(),
/// };
/// // Ids 0..=999 are cut into four slices of 250, one start in each.
/// let starts = sample.window_starts(0, 999);
/// assert_eq!(starts.len(), 4);
/// assert!(starts.iter().enumerate().all(|(slice, &start)| start / 250 == slice as u64));
/// assert_eq!(starts, sample.window_starts(0, 999));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LabelAuditSample {
    /// Picks each window's start within its slice.
    pub seed: u64,
    /// Windows per kind, one per slice of the id range.
    pub windows: NonZeroU32,
    /// Most rows one window reads.
    pub window_rows: NonZeroU32,
    /// Key and value bytes after which a window reads no further row.
    pub window_bytes: NonZeroU64,
}

impl LabelAuditSample {
    /// The id each window over `first..=last` starts at, ascending: one in
    /// each of [`Self::windows`] equal slices of the range (fewer when the
    /// range holds fewer ids than windows), at an offset that
    /// [`Self::seed`] and the slice pick.
    ///
    /// ```
    /// use std::num::{NonZeroU32, NonZeroU64};
    /// use db::index_lifecycle::LabelAuditSample;
    ///
    /// let sample = |seed| LabelAuditSample {
    ///     seed,
    ///     windows: NonZeroU32::new(8).unwrap(),
    ///     window_rows: NonZeroU32::new(1).unwrap(),
    ///     window_bytes: NonZeroU64::new(1).unwrap(),
    /// };
    /// // Three ids hold three slices.
    /// assert_eq!(sample(1).window_starts(10, 12), [10, 11, 12]);
    /// // Other seeds start the windows elsewhere.
    /// assert_ne!(sample(1).window_starts(0, 1 << 40), sample(2).window_starts(0, 1 << 40));
    /// ```
    ///
    /// # Panics
    ///
    /// When `first > last`.
    #[must_use]
    pub fn window_starts(&self, first: u64, last: u64) -> Vec<u64> {
        assert!(first <= last, "window range {first}..={last} is empty");
        let span = u128::from(last - first) + 1;
        let windows = u128::from(self.windows.get());
        (0..self.windows.get())
            .filter_map(|slice| {
                let begin = span * u128::from(slice) / windows;
                let len = span * (u128::from(slice) + 1) / windows - begin;
                (len > 0).then(|| {
                    let pick =
                        xxhash_rust::xxh3::xxh3_64_with_seed(&slice.to_be_bytes(), self.seed);
                    let offset = begin + u128::from(pick) % len;
                    first + u64::try_from(offset).expect("an offset inside first..=last fits u64")
                })
            })
            .collect()
    }
}

/// How one label's bitmap compares with the rows carrying the label.
#[derive(Debug, Clone, PartialEq)]
pub struct LabelBitmapFinding {
    /// Whether the label is a node or an edge label.
    pub kind: IndexElementKind,
    /// The label.
    pub label: String,
    /// Rows read carrying the label: every such row in a full audit, those
    /// inside the windows in a sampled one.
    pub rows: u64,
    /// Members of the label's bitmap, all of them, whichever scan ran.
    pub members: u64,
    /// Ids of rows read carrying the label that its bitmap lacks: label
    /// scans and index builds miss them.
    pub missing: RoaringTreemap,
    /// Bitmap members whose row is gone or carries another label, which every
    /// reader skips: all of them in a full audit, those inside the windows'
    /// id ranges in a sampled one. While the store reads hash rows, rows of a
    /// label whose hash equals this one's count here.
    pub extra: u64,
}

/// Every label's bitmap compared with the rows carrying the label, at one
/// snapshot.
///
/// ```
/// use db::index_lifecycle::{LabelAuditScan, LabelBitmapAudit};
///
/// // A store with no labelled row has nothing missing.
/// assert!(LabelBitmapAudit::default().is_complete());
/// assert_eq!(LabelBitmapAudit::default().scan, LabelAuditScan::Full);
/// ```
#[derive(Debug, Clone, PartialEq, Default)]
pub struct LabelBitmapAudit {
    /// The rows the audit read.
    pub scan: LabelAuditScan,
    /// One finding per label, node labels then edge labels, each in label
    /// order: every label a row carries in a full audit; in a sampled one
    /// every label with an exact bitmap row plus any label a window read
    /// without one (only the latter while the store reads hash rows).
    pub findings: Vec<LabelBitmapFinding>,
    /// Node and edge rows read, retired edge rows included.
    pub rows_read: u64,
    /// Rows whose properties could not be decoded, so their label is unknown.
    pub unreadable_rows: u64,
}

impl LabelBitmapAudit {
    /// Whether every row read carrying a label is in that label's bitmap.
    pub fn is_complete(&self) -> bool {
        self.findings
            .iter()
            .all(|finding| finding.missing.is_empty())
    }
}

/// Compares each label bitmap of `scope` with the rows `reader` holds, in
/// `reader`'s own label layout, reading the rows `scan` names.
///
/// A full scan reads every node and edge row of the scope once, decoding
/// only `$label`, and one bitmap per label carried; it holds one id set per
/// label. A sampled scan reads two rows per kind to find its id range, its
/// windows, and each label's bitmap once. `reader` should be a snapshot, or
/// concurrent writes show as differences.
pub(crate) async fn audit(
    reader: &(impl DbReadOps + Send + Sync),
    scope: DataScope,
    scan: LabelAuditScan,
) -> Result<LabelBitmapAudit> {
    let layout = super::label_source::label_layout(reader).await?;
    let mut audit = LabelBitmapAudit {
        scan,
        ..LabelBitmapAudit::default()
    };
    let mut scratch = view::Scratch::new();
    for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
        let mut read = Read::default();
        match scan {
            LabelAuditScan::Full => {
                // The audit reads every row once: it leaves the block cache to queries.
                let mut rows = reader
                    .scan_prefix_with_options(
                        super::secondary::source_prefix(scope, kind),
                        ..,
                        &slatedb::config::ScanOptions::default().with_cache_blocks(false),
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    read.row(scope, kind, &row, &mut scratch)?;
                }
                for (label, ids) in std::mem::take(&mut read.labels) {
                    let members =
                        super::label_source::label_members(reader, layout, kind, &label, scope)
                            .await?;
                    audit
                        .findings
                        .push(compare(kind, label, &ids, &members, None));
                }
            }
            LabelAuditScan::Sampled(sample) => {
                let windows = read
                    .windows(reader, scope, kind, sample, &mut scratch)
                    .await?;
                let mut findings = Vec::new();
                if layout == LabelRowLayout::Exact {
                    let mut rows = reader
                        .scan_prefix(DataKey::data_prefix(scope, label_rows(kind).to_bytes()), ..)
                        .await?;
                    while let Some(row) = rows.next().await? {
                        let label = row_label(scope, kind, &row.key)?;
                        let members = crate::search::decode_roaring_treemap(&row.value)?;
                        let ids = read.labels.remove(&label).unwrap_or_default();
                        findings.push(compare(kind, label, &ids, &members, Some(&windows)));
                    }
                }
                // Labels a window read that no exact row names: under hash
                // rows every label, otherwise a label whose bitmap is gone.
                for (label, ids) in std::mem::take(&mut read.labels) {
                    let members =
                        super::label_source::label_members(reader, layout, kind, &label, scope)
                            .await?;
                    findings.push(compare(kind, label, &ids, &members, Some(&windows)));
                }
                findings.sort_by(|a, b| a.label.cmp(&b.label));
                audit.findings.extend(findings);
            }
        }
        audit.rows_read += read.rows;
        audit.unreadable_rows += read.unreadable;
    }
    Ok(audit)
}

/// The finding of `label` whose rows read are `ids` and whose bitmap is
/// `members`. `windows` are a sampled audit's id ranges, outside which no
/// member counts as extra; `None` for a full audit.
fn compare(
    kind: IndexElementKind,
    label: String,
    ids: &RoaringTreemap,
    members: &RoaringTreemap,
    windows: Option<&[RangeInclusive<u64>]>,
) -> LabelBitmapFinding {
    let read_members = ids.intersection_len(members);
    let in_reach = windows.map_or(members.len(), |windows| {
        windows
            .iter()
            .map(|window| {
                let below = window
                    .start()
                    .checked_sub(1)
                    .map_or(0, |before| members.rank(before));
                members.rank(*window.end()) - below
            })
            .sum()
    });
    LabelBitmapFinding {
        kind,
        rows: ids.len(),
        members: members.len(),
        missing: ids - members,
        extra: in_reach - read_members,
        label,
    }
}

/// The exact label rows of `kind`.
fn label_rows(kind: IndexElementKind) -> label::LabelScanPrefix {
    match kind {
        IndexElementKind::Node => label::LabelScanPrefix::NodeLabels,
        IndexElementKind::Edge => label::LabelScanPrefix::EdgeLabels,
    }
}

/// The label an exact label row of `kind` in `scope` is keyed by.
fn row_label(scope: DataScope, kind: IndexElementKind, key: &[u8]) -> Result<String> {
    match (kind, DataKey::parse_from_slice(scope, key)?) {
        (
            IndexElementKind::Node,
            DataKey::Data {
                kind: DataKeyKind::PropertyIndex(PropertyIndexKey::NodeLabel(key)),
                ..
            },
        ) => Ok(key.identity().label().to_owned()),
        (
            IndexElementKind::Edge,
            DataKey::Data {
                kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabel(key)),
                ..
            },
        ) => Ok(key.identity().label().to_owned()),
        _ => Err(crate::error::HelixDbError::IndexCatalogCorruption(
            "the exact label row prefix yielded another key kind".to_owned(),
        )),
    }
}

/// The source rows of one kind an audit has read.
#[derive(Default)]
struct Read {
    /// Ids of the rows read, by the label they carry.
    labels: BTreeMap<String, RoaringTreemap>,
    /// Rows read, retired edge rows included.
    rows: u64,
    /// Rows whose properties did not decode.
    unreadable: u64,
}

impl Read {
    /// Takes one source row; its entity id, `None` for a retired
    /// `[from][to]` edge row, which is no entity.
    fn row(
        &mut self,
        scope: DataScope,
        kind: IndexElementKind,
        row: &KeyValue,
        scratch: &mut view::Scratch,
    ) -> Result<Option<u64>> {
        self.rows += 1;
        let Some(id) = super::secondary::source_entity(scope, kind, &row.key)? else {
            return Ok(None);
        };
        let id = id.get();
        let Ok(properties) = view::decode_selected(&row.value, scratch, |name| name == "$label")
        else {
            self.unreadable += 1;
            return Ok(Some(id));
        };
        let Some(label) = properties
            .iter()
            .find_map(|property| property.value.as_str())
        else {
            return Ok(Some(id));
        };
        self.labels.entry(label.to_owned()).or_default().insert(id);
        Ok(Some(id))
    }

    /// Reads `sample`'s windows of `kind`'s rows; the id range each window
    /// read every row of, ascending and disjoint.
    ///
    /// A window that stops at its row or byte bound covers its start
    /// through the last entity it read; one that reaches the kind's last
    /// row covers every id from its start on, and one starting at the first
    /// row every id up to it: no row lies outside the rows. A window
    /// starting inside the previous one's range starts after it instead.
    async fn windows(
        &mut self,
        reader: &(impl DbReadOps + Send + Sync),
        scope: DataScope,
        kind: IndexElementKind,
        sample: LabelAuditSample,
        scratch: &mut view::Scratch,
    ) -> Result<Vec<RangeInclusive<u64>>> {
        let (Some(first), Some(last)) = (
            end_entity(reader, scope, kind, IterationOrder::Ascending).await?,
            end_entity(reader, scope, kind, IterationOrder::Descending).await?,
        ) else {
            return Ok(Vec::new());
        };
        let mut windows: Vec<RangeInclusive<u64>> = Vec::new();
        for start in sample.window_starts(first, last) {
            let start = match windows.last() {
                Some(previous) if *previous.end() >= start => {
                    let Some(next) = previous.end().checked_add(1) else {
                        break;
                    };
                    next
                }
                _ => start,
            };
            if start > last {
                break;
            }
            let mut rows = reader
                .scan_with_options(
                    super::label_source::source_key(scope, kind, start)
                        ..=super::label_source::source_key(scope, kind, last),
                    &slatedb::config::ScanOptions::default().with_cache_blocks(false),
                )
                .await?;
            let (mut taken, mut bytes, mut through) = (0_u32, 0_u64, None);
            let reached_last = loop {
                if taken >= sample.window_rows.get() || bytes >= sample.window_bytes.get() {
                    break false;
                }
                let Some(row) = rows.next().await? else {
                    break true;
                };
                taken += 1;
                bytes = bytes.saturating_add(
                    u64::try_from(row.key.len() + row.value.len()).unwrap_or(u64::MAX),
                );
                if let Some(id) = self.row(scope, kind, &row, scratch)? {
                    through = Some(id);
                }
            };
            let end = if reached_last {
                Some(u64::MAX)
            } else {
                through
            };
            let from = if start == first { 0 } else { start };
            // A window that read no entity before its bound covers nothing.
            if let Some(end) = end {
                windows.push(from..=end);
            }
            if reached_last {
                break;
            }
        }
        Ok(windows)
    }
}

/// Where `kind`'s first row in `scope` in `order` sorts: its entity id, or
/// the `from` id of a retired `[from][to]` edge row, which sorts just after
/// that id's own row; `None` when the scope holds no row of the kind.
///
/// It reads one row whichever kind it is: skipping retired rows to the
/// first entity would read every retired row a store still holds. The
/// windows stay exact over that position: the first window covers every id
/// below it, the last reads through its id's own row, and a window that
/// reads only retired rows covers no id.
async fn end_entity(
    reader: &(impl DbReadOps + Send + Sync),
    scope: DataScope,
    kind: IndexElementKind,
    order: IterationOrder,
) -> Result<Option<u64>> {
    let mut rows = reader
        .scan_prefix_with_options(
            super::secondary::source_prefix(scope, kind),
            ..,
            &slatedb::config::ScanOptions::default().with_order(order),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(super::label_source::cursor_id(scope, kind, &row.key)?))
}

#[cfg(test)]
#[path = "../../tests/unit/index_lifecycle_label_audit.rs"]
mod tests;
