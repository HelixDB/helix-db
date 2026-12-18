//! Typed physical namespace for persisted vector rows.
//!
//! This module is the storage boundary between logical `VectorKey` values and
//! tenant-scoped SlateDB bytes. A `VectorRowKeyspace` binds the complete physical
//! name and request scope once and derives the stable index ID internally, so
//! callers cannot pair a name with the wrong compact namespace. It delegates
//! logical serialization to the canonical `encoding::v2` key types and therefore
//! does not change persisted key bytes or row codecs. The migration pagers in
//! `migration` read through the same typed rows.

pub(super) mod migration;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound;

use bytes::Bytes;
use slatedb::config::ScanOptions;
use slatedb::DbReadOps;

use crate::batch_reads::BatchReads;

use crate::encoding::error::EncodingError;
use crate::encoding::keys::{scope::DataScope, DataKey, DataKeyKind};
use crate::encoding::v2::keys::indexes::vector::names::index_id_from_name;
use crate::encoding::v2::keys::indexes::vector::{
    VectorEntryCandidateKey, VectorEntryCandidateNodeKey, VectorEntryCandidatePrefixKey,
    VectorIndexMetadataKey, VectorItemKey, VectorItemPrefixKey, VectorKey,
    VectorLayer0NeighborsKey, VectorMemoryPrefixKey, VectorReverseEdgeKey,
    VectorReverseEdgePrefixKey, VectorSimHashDirectoryKey, VectorSimHashDirectoryPrefixKey,
    VectorSimHashKey, VectorStorageLane, VectorUpperNeighborsKey, VectorUpperVectorKey,
};
use crate::encoding::v2::legacy::vector::metadata::decode_legacy_metadata;
use crate::encoding::v2::values::indexes::vector::{
    decode_layer0_neighbors, encode_layer0_neighbors,
    entry_candidate::{decode_entry_candidate_layer, encode_entry_candidate_layer},
    markers::{
        decode_simhash_directory_marker_v1, encode_empty_marker, encode_simhash_directory_marker_v1,
    },
    metadata::{decode_metadata, encode_metadata},
    neighbors::{decode_upper_neighbors, encode_upper_neighbors},
    simhash::decode_simhash,
};
use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::index_lifecycle::{ValidatedVectorIndexDefinition, VectorPhysicalIndexId};

use super::configuration::{ProvenVectorMetadata, VectorIndexState, VectorMetadataContractError};
use super::simhash::SimHash;
use super::{MeasuredVectorTransaction, VectorIndexMetadata};

/// Bytes one [`VectorRows::warm_object_store_parts`] pass charged: each
/// range's key and value bytes rounded up to whole object-store parts, the
/// least the tier stores for it. Shadowed versions a scan skips are not
/// charged; the tier's own eviction still bounds its size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PartWarm {
    /// Every range was read.
    Complete(u64),
    /// Reading stopped before the row that would pass the byte budget.
    BudgetExhausted(u64),
}

/// A warm pass that failed after charging `charged` bytes, as [`PartWarm`]
/// counts them.
#[derive(Debug)]
pub(crate) struct PartWarmFailure {
    pub(crate) charged: u64,
    pub(crate) error: HelixDbError,
}

/// How one range scan of a warm pass ended.
enum RangeEnd {
    Complete,
    BudgetExhausted,
    Failed(HelixDbError),
}

/// Reads the rows of one opened range scan to the end and returns their key
/// and value bytes, stopping before the row that would take `charged` plus
/// those bytes, rounded up to whole `part`s as the range is charged, past
/// `budget`. A range's charge therefore never takes the total past `budget`.
async fn drain_rows(
    rows: Result<slatedb::DbIterator, slatedb::Error>,
    charged: u64,
    part: u64,
    budget: u64,
) -> (u64, RangeEnd) {
    let mut rows = match rows {
        Ok(rows) => rows,
        Err(error) => return (0, RangeEnd::Failed(error.into())),
    };
    let mut read = 0u64;
    loop {
        let row = match rows.next().await {
            Ok(Some(row)) => row,
            Ok(None) => return (read, RangeEnd::Complete),
            Err(error) => return (read, RangeEnd::Failed(error.into())),
        };
        let Some(total) = u64::try_from(row.key.len() + row.value.len())
            .ok()
            .and_then(|row_bytes| read.checked_add(row_bytes))
            .filter(|total| {
                total
                    .checked_next_multiple_of(part)
                    .and_then(|whole_parts| charged.checked_add(whole_parts))
                    .is_some_and(|charge| charge <= budget)
            })
        else {
            return (read, RangeEnd::BudgetExhausted);
        };
        read = total;
    }
}

/// Bound physical namespace for every current-format row of one vector index.
///
/// Equality is namespace identity: the full physical name, its compact row
/// namespace, and the tenant scope. The batch-read policy only tunes how this
/// handle fetches rows, so row tokens stay valid across handles of one
/// namespace whatever policy each was built with.
#[derive(Debug, Clone)]
pub(crate) struct VectorRowKeyspace {
    physical_name: String,
    index_id: u64,
    scope: DataScope,
    batch_reads: BatchReads,
}

impl PartialEq for VectorRowKeyspace {
    fn eq(&self, other: &Self) -> bool {
        self.physical_name == other.physical_name
            && self.index_id == other.index_id
            && self.scope == other.scope
    }
}

impl Eq for VectorRowKeyspace {}

/// Opaque keyspace-bound identity of one canonical deployed vector payload row.
///
/// Search and mutation may order or pass this token back to typed storage, but
/// cannot access or construct its physical bytes. This prevents raw key handling
/// from leaking out of the storage boundary without changing deployed keys.
#[derive(Debug, Clone)]
pub(crate) struct CanonicalVectorRowKey {
    scope: DataScope,
    index_id: u64,
    order_code: u64,
    node_id: NodeId,
    physical_key: Bytes,
}

impl CanonicalVectorRowKey {
    /// Compares two tokens in their deployed physical-key order.
    ///
    /// Vector fetches use this ordering to preserve SlateDB locality before a
    /// batch read. It intentionally exposes only the comparison result: callers
    /// still cannot inspect, construct, or submit raw physical key bytes.
    pub(crate) fn physical_order(&self, other: &Self) -> std::cmp::Ordering {
        self.physical_key.cmp(&other.physical_key)
    }
}

impl VectorRowKeyspace {
    /// Binds a complete physical name and derives its compact row namespace.
    ///
    /// Derivation inside this constructor, together with private fields,
    /// prevents a full name and its persisted `u64` namespace from disagreeing
    /// at any storage call site.
    #[cfg(test)]
    pub(crate) fn new(physical_name: String, scope: DataScope) -> Self {
        let index_id = index_id_from_name(&physical_name);
        Self {
            physical_name,
            index_id,
            scope,
            batch_reads: BatchReads::Single,
        }
    }

    /// Binds the hash-derived namespace used by a persisted pre-V2 definition.
    pub(crate) fn from_legacy_name(physical_name: String, scope: DataScope) -> Self {
        let index_id = index_id_from_name(&physical_name);
        Self {
            physical_name,
            index_id,
            scope,
            batch_reads: BatchReads::Single,
        }
    }

    /// Binds a canonical V2 physical ID without hashing its diagnostic name.
    pub(crate) fn from_allocated(
        physical_name: String,
        physical_index_id: VectorPhysicalIndexId,
        scope: DataScope,
    ) -> Self {
        Self {
            physical_name,
            index_id: physical_index_id.get(),
            scope,
            batch_reads: BatchReads::Single,
        }
    }

    /// Selects how batch reads in this namespace fetch their rows.
    ///
    /// Every constructor starts with [`BatchReads::Single`]; only a caller
    /// that knows its database has a SlateDB block cache opts into
    /// [`BatchReads::Concurrent`].
    pub(crate) fn with_batch_reads(mut self, batch_reads: BatchReads) -> Self {
        self.batch_reads = batch_reads;
        self
    }

    /// Returns the complete physical name bound to this row namespace.
    pub(crate) fn physical_name(&self) -> &str {
        &self.physical_name
    }

    /// Returns the stable ID encoded by every logical vector row key.
    pub(crate) const fn index_id(&self) -> u64 {
        self.index_id
    }

    /// Returns the outer tenant namespace applied to every physical row key.
    pub(crate) const fn scope(&self) -> DataScope {
        self.scope
    }

    /// Encodes one typed logical key in this keyspace's physical namespace.
    ///
    /// Logical key serialization remains owned by `encoding::v2`; this method
    /// only applies the bound tenant scope at the final storage boundary.
    pub(crate) fn key(&self, key: VectorKey) -> Bytes {
        DataKey::Data {
            scope: self.scope,
            kind: DataKeyKind::Vector(key),
        }
        .to_bytes()
    }

    /// Binds one node and SimHash order code to its deployed payload row.
    ///
    /// Construction remains here so callers cannot bypass tenant scoping or
    /// accidentally pair a node with another index's compact ID. The resulting
    /// token carries only the copyable namespace identity needed to reject
    /// cross-index use; it adds no persisted state and retains the existing
    /// `VectorItemKey` bytes exactly.
    pub(crate) fn canonical_vector_row_key(
        &self,
        node_id: NodeId,
        order_code: u64,
    ) -> CanonicalVectorRowKey {
        CanonicalVectorRowKey {
            scope: self.scope,
            index_id: self.index_id,
            order_code,
            node_id,
            physical_key: self.key(VectorKey::Vector(VectorItemKey::new(
                self.index_id,
                order_code,
                node_id,
            ))),
        }
    }

    /// Removes this keyspace's tenant prefix from a key returned by a scan.
    ///
    /// A key outside the bound namespace is an invariant violation rather than
    /// a skippable row because accepting it could cross tenant boundaries.
    pub(crate) fn strip_physical_key<'a>(&self, key: &'a [u8]) -> Result<&'a [u8], HelixDbError> {
        self.scope.strip_key(key).ok_or_else(|| {
            HelixDbError::InvariantViolation(
                "tenant-scoped vector scan returned key outside tenant prefix".to_string(),
            )
        })
    }
}

/// Which stored encoding a namespace's metadata row uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorMetadataEncoding {
    /// The encoding every generation writes.
    Current,
    /// The frozen encoding of namespaces written before generations existed.
    Legacy,
}

/// What a namespace's metadata row is under the definition it was opened with.
#[derive(Debug)]
pub(crate) enum VectorMetadataOpen {
    /// The row is the one the definition gives this namespace.
    Proven(ProvenVectorMetadata),
    /// The namespace has no metadata row.
    Missing,
    /// The row is valid and carries this namespace's name, but stores another
    /// configuration.
    AnotherContract {
        /// The stored row.
        metadata: VectorIndexMetadata,
        /// The graph state the stored row describes.
        state: VectorIndexState,
    },
}

/// Typed read access to current-format rows in one bound vector namespace.
///
/// The wrapper borrows an arbitrary `DbReadOps` snapshot or transaction so
/// search tests can supply narrow read fakes without exposing raw row bytes to
/// the search algorithm.
pub(crate) struct VectorRows<'a, R: ?Sized> {
    read: &'a R,
    keyspace: &'a VectorRowKeyspace,
}

/// Opaque current-format row selected for bounded generation cleanup.
///
/// The physical key never leaves this module. Input/output measurements are
/// exposed so the lifecycle driver can admit a complete batch before passing
/// the token back to [`VectorWriteRows::delete_cleanup_row`]. A token is also
/// a position [`VectorRows::cleanup_scan`] can start from.
#[derive(Debug, Clone)]
pub(crate) struct VectorCleanupRow {
    keyspace: VectorRowKeyspace,
    physical_key: Bytes,
    input_bytes: u64,
}

impl VectorCleanupRow {
    /// Returns the exact scanned key-plus-value byte count.
    pub(crate) const fn input_bytes(&self) -> u64 {
        self.input_bytes
    }

    /// Returns the exact staged-delete key byte count.
    pub(crate) fn output_bytes(&self) -> u64 {
        self.physical_key.len() as u64
    }

    /// Returns whether `keyspace` issued this token.
    pub(crate) fn belongs_to(&self, keyspace: &VectorRowKeyspace) -> bool {
        &self.keyspace == keyspace
    }
}

/// Where a cleanup scan of one keyspace starts.
#[derive(Debug, Clone, Copy)]
pub(crate) enum VectorCleanupFrom<'a> {
    /// The first lane's prefix: the scan is exhaustive.
    Start,
    /// Just past this row, in its lane: the rows before it are not visited.
    After(&'a VectorCleanupRow),
    /// This row itself, in its lane: the rows before it are not visited.
    At(&'a VectorCleanupRow),
}

/// Typed scan over the current vector storage lanes, from one start.
pub(crate) struct VectorCleanupScan {
    keyspace: VectorRowKeyspace,
    lanes: VecDeque<(VectorStorageLane, slatedb::DbIterator)>,
}

/// Exhaustive typed scan over only one vector SimHash-directory prefix.
pub(crate) struct VectorSimHashDirectoryCleanupScan {
    keyspace: VectorRowKeyspace,
    rows: slatedb::DbIterator,
}

impl VectorCleanupScan {
    /// Narrows the scan to the lanes `keep` accepts.
    pub(crate) fn retain_lanes(mut self, keep: impl Fn(VectorStorageLane) -> bool) -> Self {
        self.lanes.retain(|(lane, _)| keep(*lane));
        self
    }

    /// Returns the next exact row while rejecting cross-lane or cross-index data.
    pub(crate) async fn next(&mut self) -> Result<Option<VectorCleanupRow>, HelixDbError> {
        loop {
            let Some((expected_lane, rows)) = self.lanes.front_mut() else {
                return Ok(None);
            };
            let Some(row) = rows.next().await? else {
                self.lanes.pop_front();
                continue;
            };
            let logical = self.keyspace.strip_physical_key(&row.key)?;
            let key = VectorKey::parse_from_slice(logical)?;
            if key.index_id() != self.keyspace.index_id() || key.storage_lane() != *expected_lane {
                return Err(HelixDbError::InvariantViolation(
                    "vector cleanup scan escaped its bound physical lane".to_string(),
                ));
            }
            let input_bytes = row
                .key
                .len()
                .checked_add(row.value.len())
                .and_then(|bytes| u64::try_from(bytes).ok())
                .ok_or_else(|| {
                    HelixDbError::InvariantViolation(
                        "vector cleanup input measurement overflowed u64".to_string(),
                    )
                })?;
            return Ok(Some(VectorCleanupRow {
                keyspace: self.keyspace.clone(),
                physical_key: row.key,
                input_bytes,
            }));
        }
    }
}

impl VectorSimHashDirectoryCleanupScan {
    /// Returns the next exact directory row while rejecting namespace escape.
    pub(crate) async fn next(&mut self) -> Result<Option<VectorCleanupRow>, HelixDbError> {
        let Some(row) = self.rows.next().await? else {
            return Ok(None);
        };
        let logical = self.keyspace.strip_physical_key(&row.key)?;
        let VectorKey::SimHashDirectory(key) = VectorKey::parse_from_slice(logical)? else {
            return Err(HelixDbError::InvariantViolation(
                "SimHash directory cleanup scan returned another vector key kind".to_string(),
            ));
        };
        if key.index_id() != self.keyspace.index_id() {
            return Err(HelixDbError::InvariantViolation(
                "SimHash directory cleanup scan escaped its physical index".to_string(),
            ));
        }
        let input_bytes = row
            .key
            .len()
            .checked_add(row.value.len())
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "SimHash directory cleanup input measurement overflowed u64".to_string(),
                )
            })?;
        Ok(Some(VectorCleanupRow {
            keyspace: self.keyspace.clone(),
            physical_key: row.key,
            input_bytes,
        }))
    }
}

/// Decoded state of one entry-candidate node-layer row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EntryCandidateLayerRow {
    /// No node-layer row exists.
    Missing,
    /// The row contains this valid deployed layer value.
    Present(u16),
    /// Bytes exist but do not decode as the deployed layer value.
    Corrupt,
}

/// Decoded state of one deployed SimHash row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SimHashRow {
    /// No SimHash row exists for the requested node.
    Missing,
    /// The row contains one valid deployed 64-bit SimHash.
    Present(SimHash),
    /// Bytes exist but do not match the deployed SimHash codec.
    Corrupt,
}

/// One predicate-agnostic routing entry ordered by persisted SimHash code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SimHashDirectoryEntry {
    order_code: u64,
    node_id: NodeId,
}

impl SimHashDirectoryEntry {
    /// Returns the persisted locality-preserving SimHash order code.
    pub(crate) const fn order_code(self) -> u64 {
        self.order_code
    }

    /// Returns the exact entity ID represented by this routing row.
    pub(crate) const fn node_id(self) -> NodeId {
        self.node_id
    }
}

/// One bounded directory scan with exact decoded key/value input measurement.
#[derive(Debug)]
pub(crate) struct SimHashDirectoryWindow {
    entries: Vec<SimHashDirectoryEntry>,
    decoded_bytes: usize,
}

impl SimHashDirectoryWindow {
    /// Returns the validated entries in persisted locality order.
    pub(crate) fn entries(&self) -> &[SimHashDirectoryEntry] {
        &self.entries
    }

    /// Consumes the window and returns its validated entries.
    pub(crate) fn into_entries(self) -> Vec<SimHashDirectoryEntry> {
        self.entries
    }

    /// Returns exact physical key-plus-value bytes decoded by this scan.
    pub(crate) const fn decoded_bytes(&self) -> usize {
        self.decoded_bytes
    }
}

/// One typed row from the sorted entry-candidate scan.
///
/// The physical key remains private so repair code can request deletion without
/// gaining raw-byte access.
pub(crate) struct EntryCandidateRow<'a> {
    keyspace: &'a VectorRowKeyspace,
    physical_key: Bytes,
    node_id: NodeId,
    layer: u16,
}

impl EntryCandidateRow<'_> {
    /// Returns the candidate node encoded in the sorted row.
    pub(crate) const fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// Returns the candidate layer encoded in descending-priority order.
    pub(crate) const fn layer(&self) -> u16 {
        self.layer
    }
}

/// Typed iterator over parseable sorted entry-candidate rows.
pub(crate) struct EntryCandidateScan<'a> {
    rows: slatedb::DbIterator,
    keyspace: &'a VectorRowKeyspace,
}

/// Typed reverse-edge sources and opaque cleanup tokens for one target node.
///
/// Sources are canonicalized by layer for graph repair. Physical locator keys
/// remain private and are bound to the originating keyspace, allowing deletion
/// without exposing raw bytes or permitting cross-index cleanup.
pub(crate) struct ReverseSourcesForTarget {
    keyspace: VectorRowKeyspace,
    sources_by_layer: BTreeMap<u16, Vec<NodeId>>,
    /// Every scanned key, with the `(layer, source)` link it locates, or
    /// `None` for a malformed key or one naming another target.
    locator_keys: Vec<(Bytes, Option<(u16, NodeId)>)>,
}

impl ReverseSourcesForTarget {
    /// Returns the canonical source map used to discover repair layers.
    pub(crate) fn sources_by_layer(&self) -> &BTreeMap<u16, Vec<NodeId>> {
        &self.sources_by_layer
    }

    /// Returns canonical sources that reference the target on one layer.
    pub(crate) fn sources_at(&self, layer: u16) -> &[NodeId] {
        self.sources_by_layer
            .get(&layer)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }
}

impl<'a> EntryCandidateScan<'a> {
    /// Returns the next typed candidate, skipping foreign or malformed row kinds.
    ///
    /// Tenant-prefix mismatches fail closed because they indicate a storage
    /// isolation violation; malformed logical keys retain the deployed tolerant
    /// scan behavior and are ignored.
    pub(crate) async fn next(&mut self) -> Result<Option<EntryCandidateRow<'a>>, HelixDbError> {
        while let Some(row) = self.rows.next().await? {
            let logical_key = self.keyspace.strip_physical_key(&row.key)?;
            let Ok(VectorKey::EntryCandidateSorted(candidate)) =
                VectorKey::parse_from_slice(logical_key)
            else {
                continue;
            };
            return Ok(Some(EntryCandidateRow {
                keyspace: self.keyspace,
                physical_key: row.key,
                node_id: candidate.node_id(),
                layer: candidate.layer(),
            }));
        }
        Ok(None)
    }
}

impl<'a, R: ?Sized> VectorRows<'a, R> {
    /// Binds a read backend to one already complete physical row namespace.
    pub(crate) const fn new(read: &'a R, keyspace: &'a VectorRowKeyspace) -> Self {
        Self { read, keyspace }
    }
}

impl<R> VectorRows<'_, R>
where
    R: DbReadOps + Send + Sync + ?Sized,
{
    /// Batch-reads caller-ordered keys under this keyspace's batch policy.
    ///
    /// HNSW row batches are random by construction (neighbor IDs,
    /// SimHash-ordered payloads), so a cold batch read with one call waits for
    /// one block fetch per key; [`BatchReads::Concurrent`] overlaps them.
    /// Results keep caller order.
    async fn multi_get_rows<K>(&self, keys: &[K]) -> Result<Vec<Option<Bytes>>, HelixDbError>
    where
        K: AsRef<[u8]> + Send + Sync,
    {
        self.keyspace.batch_reads.multi_get(self.read, keys).await
    }

    /// Streams the rows a search reads at random once, so SlateDB's
    /// object-store tier holds their parts before any search needs them: the
    /// hot lane (upper-layer rows, SimHashes and layer-0 neighbour rows, which
    /// vector memory may hold only in part), payloads, and the SimHash
    /// directory when `directory` is set, in that order.
    ///
    /// Rows are discarded and never enter the block cache; SlateDB reads
    /// `read_ahead` bytes, one object-store part, ahead of the scan. Reading
    /// stops before the row that would take the charged bytes (see
    /// [`PartWarm`]) past `budget`. A failed scan reports what it charged
    /// before failing.
    pub(crate) async fn warm_object_store_parts(
        &self,
        directory: bool,
        read_ahead: usize,
        budget: u64,
    ) -> Result<PartWarm, PartWarmFailure> {
        let index_id = self.keyspace.index_id();
        let options = ScanOptions::default()
            .with_cache_blocks(false)
            .with_read_ahead_bytes(read_ahead)
            .with_max_fetch_tasks(1);
        let part = u64::try_from(read_ahead.max(1)).unwrap_or(u64::MAX);
        let prefixes = [
            Some(VectorKey::MemoryPrefix(VectorMemoryPrefixKey::new(
                index_id,
            ))),
            Some(VectorKey::VectorPrefix(VectorItemPrefixKey::new(index_id))),
            directory.then(|| {
                VectorKey::SimHashDirectoryPrefix(VectorSimHashDirectoryPrefixKey::new(index_id))
            }),
        ];
        let mut charged = 0u64;
        // One range at a time, so one iterator pins storage state at once.
        for prefix in prefixes.into_iter().flatten() {
            let rows = self
                .read
                .scan_prefix_with_options(self.keyspace.key(prefix), .., &options)
                .await;
            let (read, end) = drain_rows(rows, charged, part, budget).await;
            charged = charged.saturating_add(read.next_multiple_of(part));
            debug_assert!(
                charged <= budget,
                "a range is admitted only while its whole parts fit the budget"
            );
            match end {
                RangeEnd::Complete => {}
                RangeEnd::BudgetExhausted => return Ok(PartWarm::BudgetExhausted(charged)),
                RangeEnd::Failed(error) => return Err(PartWarmFailure { charged, error }),
            }
        }
        Ok(PartWarm::Complete(charged))
    }

    /// Opens a cleanup scan over the current physical lanes, in
    /// [`VectorStorageLane::ALL`] order, from `from`.
    ///
    /// A scan from a row of this keyspace starts in that row's lane and
    /// continues through the later lanes. It seeks to the row instead of
    /// reading the tombstones of the rows deleted before it, and it does not
    /// visit earlier keys, so only a scan from the start is exhaustive.
    pub(crate) async fn cleanup_scan(
        &self,
        from: VectorCleanupFrom<'_>,
    ) -> Result<VectorCleanupScan, HelixDbError> {
        let resume = match from {
            VectorCleanupFrom::Start => None,
            VectorCleanupFrom::After(row) | VectorCleanupFrom::At(row) => {
                if !row.belongs_to(self.keyspace) {
                    return Err(HelixDbError::InvariantViolation(
                        "vector cleanup row belongs to another physical keyspace".to_string(),
                    ));
                }
                let logical = self.keyspace.strip_physical_key(&row.physical_key)?;
                Some((
                    VectorKey::parse_from_slice(logical)?.storage_lane(),
                    &row.physical_key,
                ))
            }
        };
        let mut lanes = VecDeque::with_capacity(VectorStorageLane::ALL.len());
        for lane in VectorStorageLane::ALL
            .into_iter()
            .skip_while(|lane| resume.is_some_and(|(resumed, _)| resumed != *lane))
        {
            let prefix = self.keyspace.key(lane.prefix_key(self.keyspace.index_id()));
            let start = match resume {
                Some((resumed, key)) if resumed == lane => {
                    let Some(suffix) = key.strip_prefix(prefix.as_ref()) else {
                        return Err(HelixDbError::InvariantViolation(
                            "vector cleanup row escaped its physical lane".to_string(),
                        ));
                    };
                    let suffix = Bytes::copy_from_slice(suffix);
                    match from {
                        VectorCleanupFrom::At(_) => Bound::Included(suffix),
                        VectorCleanupFrom::After(_) | VectorCleanupFrom::Start => {
                            Bound::Excluded(suffix)
                        }
                    }
                }
                Some(_) | None => Bound::Unbounded,
            };
            lanes.push_back((
                lane,
                self.read
                    .scan_prefix(prefix, (start, Bound::Unbounded))
                    .await?,
            ));
        }
        Ok(VectorCleanupScan {
            keyspace: self.keyspace.clone(),
            lanes,
        })
    }

    /// Opens an exhaustive scan over only the typed SimHash-directory prefix.
    pub(crate) async fn simhash_directory_cleanup_scan(
        &self,
    ) -> Result<VectorSimHashDirectoryCleanupScan, HelixDbError> {
        let prefix = self.keyspace.key(VectorKey::SimHashDirectoryPrefix(
            VectorSimHashDirectoryPrefixKey::new(self.keyspace.index_id()),
        ));
        Ok(VectorSimHashDirectoryCleanupScan {
            keyspace: self.keyspace.clone(),
            rows: self.read.scan_prefix(prefix, ..).await?,
        })
    }

    /// Opens this namespace's metadata row under `definition`.
    ///
    /// This is the one place a stored metadata row is proven to be the row
    /// `definition` gives this namespace. A row that does not decode, whose
    /// state contradicts itself, or that stores another name is an error, in
    /// that order, exactly as [`Self::metadata`] reports it. A row that
    /// stores another configuration, and an absent row, are answers: each
    /// caller words them for the operation it serves.
    pub(crate) async fn open(
        &self,
        definition: &ValidatedVectorIndexDefinition,
        encoding: VectorMetadataEncoding,
    ) -> Result<VectorMetadataOpen, HelixDbError> {
        let stored = match encoding {
            VectorMetadataEncoding::Current => self.metadata().await?,
            VectorMetadataEncoding::Legacy => self.legacy_metadata().await?,
        };
        let Some(metadata) = stored else {
            return Ok(VectorMetadataOpen::Missing);
        };
        match metadata.prove_contract(definition, self.keyspace.physical_name()) {
            Ok(proven) => Ok(VectorMetadataOpen::Proven(proven)),
            Err(VectorMetadataContractError::InvalidState(error)) => Err(error.into()),
            Err(VectorMetadataContractError::AnotherContract { metadata, state }) => {
                Ok(VectorMetadataOpen::AnotherContract {
                    metadata: *metadata,
                    state,
                })
            }
        }
    }

    /// Reads and validates the deployed metadata row without exposing bytes.
    ///
    /// Structural state and the complete physical name are checked before the
    /// value can enter search or mutation. Absence remains `None`; malformed or
    /// colliding rows fail closed with the existing public error variants.
    pub(crate) async fn metadata(&self) -> Result<Option<VectorIndexMetadata>, HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                self.keyspace.index_id(),
            )));
        let Some(data) = self.read.get(key).await? else {
            return Ok(None);
        };
        let metadata = decode_metadata(&data)
            .map_err(|error| HelixDbError::Encoding(EncodingError::Rkyv(error.to_string())))?;
        metadata.validated_state()?;
        if metadata.config.index_name != self.keyspace.physical_name() {
            return Err(HelixDbError::Config(format!(
                "Vector index id collision: requested '{}', stored '{}'",
                self.keyspace.physical_name(),
                metadata.config.index_name
            )));
        }
        Ok(Some(metadata))
    }

    /// Reads the frozen pre-V2 production metadata shape for migration only.
    pub(crate) async fn legacy_metadata(
        &self,
    ) -> Result<Option<VectorIndexMetadata>, HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                self.keyspace.index_id(),
            )));
        let Some(data) = self.read.get(key).await? else {
            return Ok(None);
        };
        let metadata = decode_legacy_metadata(&data).map_err(HelixDbError::Encoding)?;
        metadata.validated_state()?;
        if metadata.config.index_name != self.keyspace.physical_name() {
            return Err(HelixDbError::Config(format!(
                "Vector index id collision: requested '{}', stored '{}'",
                self.keyspace.physical_name(),
                metadata.config.index_name
            )));
        }
        Ok(Some(metadata))
    }

    /// Measures the exact deployed metadata point-read key and value bytes.
    ///
    /// Absence still charges the complete typed lookup key. The operation is
    /// read-only and does not decode or rewrite the stored value.
    #[cfg(test)]
    pub(crate) async fn metadata_input_bytes(&self) -> Result<u64, HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                self.keyspace.index_id(),
            )));
        let value = self.read.get(&key).await?;
        key.len()
            .checked_add(value.as_ref().map_or(0, Bytes::len))
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "vector metadata input measurement overflowed u64".to_string(),
                )
            })
    }

    /// Reads one deployed layer-0 neighbor row as a typed list.
    ///
    /// A missing row is the deployed empty-neighbor state. Decoding remains in
    /// this storage boundary so graph traversal never handles persisted bytes.
    pub(crate) async fn layer0_neighbors(
        &self,
        node_id: NodeId,
    ) -> Result<Vec<NodeId>, HelixDbError> {
        Ok(self.layer0_neighbor_row(node_id).await?.unwrap_or_default())
    }

    /// Reads one layer-0 row while preserving physical absence.
    ///
    /// Mutation caching uses this distinction so an unloaded row, a known
    /// absent row, and a present encoded empty set cannot collapse together.
    pub(crate) async fn layer0_neighbor_row(
        &self,
        node_id: NodeId,
    ) -> Result<Option<Vec<NodeId>>, HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                self.keyspace.index_id(),
                node_id,
            )));
        let Some(value) = self.read.get(key).await? else {
            return Ok(None);
        };
        decode_layer0_neighbors(&value)
            .map(Some)
            .map_err(Into::into)
    }

    /// Tests physical presence of one layer-0 row without decoding its value.
    ///
    /// Missing-SimHash recovery intentionally treats any companion row bytes,
    /// including malformed ones, as evidence that the node is not absent.
    pub(crate) async fn layer0_row_exists(&self, node_id: NodeId) -> Result<bool, HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                self.keyspace.index_id(),
                node_id,
            )));
        Ok(self.read.get(key).await?.is_some())
    }

    /// Batch-tests layer-0 row presence while preserving caller order.
    ///
    /// Values are deliberately not decoded for the same corruption-recovery
    /// contract as [`Self::layer0_row_exists`].
    pub(crate) async fn layer0_rows_exist(
        &self,
        node_ids: &[NodeId],
    ) -> Result<Vec<bool>, HelixDbError> {
        if node_ids.is_empty() {
            return Ok(Vec::new());
        }
        let keys = node_ids
            .iter()
            .map(|node_id| {
                self.keyspace
                    .key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                        self.keyspace.index_id(),
                        *node_id,
                    )))
            })
            .collect::<Vec<_>>();
        Ok(self
            .multi_get_rows(&keys)
            .await?
            .into_iter()
            .map(|row| row.is_some())
            .collect())
    }

    /// Batch-reads deployed layer-0 rows while preserving caller order.
    ///
    /// `None` distinguishes a physically absent row from a present encoded
    /// empty list, which corruption recovery uses when validating companion
    /// state. Present rows are decoded before crossing the storage boundary.
    pub(crate) async fn layer0_neighbor_rows(
        &self,
        node_ids: &[NodeId],
    ) -> Result<Vec<Option<Vec<NodeId>>>, HelixDbError> {
        if node_ids.is_empty() {
            return Ok(Vec::new());
        }
        let keys = node_ids
            .iter()
            .map(|node_id| {
                self.keyspace
                    .key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                        self.keyspace.index_id(),
                        *node_id,
                    )))
            })
            .collect::<Vec<_>>();
        self.multi_get_rows(&keys)
            .await?
            .into_iter()
            .map(|row| {
                row.map(|value| decode_layer0_neighbors(&value))
                    .transpose()
                    .map_err(Into::into)
            })
            .collect()
    }

    /// Reads and decodes one deployed upper-layer neighbor row.
    ///
    /// Physical absence remains `None`; present bytes are validated before the
    /// graph traversal can observe them. The deployed key and value codecs are
    /// unchanged and remain confined to this storage boundary.
    pub(crate) async fn upper_neighbors(
        &self,
        layer: u16,
        node_id: NodeId,
    ) -> Result<Option<Vec<NodeId>>, HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(
                self.keyspace.index_id(),
                layer,
                node_id,
            )));
        self.read
            .get(key)
            .await?
            .map(|value| decode_upper_neighbors(&value))
            .transpose()
            .map_err(Into::into)
    }

    /// Reads one deployed upper-layer vector payload by typed node identity.
    ///
    /// The opaque payload is returned only to the item-decoding/cache boundary;
    /// callers cannot construct or submit its physical key.
    #[cfg(test)]
    pub(crate) async fn upper_vector_row(
        &self,
        node_id: NodeId,
    ) -> Result<Option<Bytes>, HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::UpperVector(VectorUpperVectorKey::new(
                self.keyspace.index_id(),
                node_id,
            )));
        self.read.get(key).await.map_err(Into::into)
    }

    /// Batch-reads deployed upper-layer payloads while preserving node order.
    ///
    /// An empty input performs no I/O. Key construction stays tenant- and
    /// index-bound even when mutation hydration batches many nodes.
    pub(crate) async fn upper_vector_rows(
        &self,
        node_ids: &[NodeId],
    ) -> Result<Vec<Option<Bytes>>, HelixDbError> {
        if node_ids.is_empty() {
            return Ok(Vec::new());
        }
        let keys = node_ids
            .iter()
            .map(|node_id| {
                self.keyspace
                    .key(VectorKey::UpperVector(VectorUpperVectorKey::new(
                        self.keyspace.index_id(),
                        *node_id,
                    )))
            })
            .collect::<Vec<_>>();
        self.multi_get_rows(&keys).await
    }

    /// Batch-reads deployed SimHash rows as closed decoded states.
    ///
    /// Corruption is kept distinct from absence so the owning search or
    /// mutation operation can attach node-specific diagnostic context without
    /// handling raw persisted bytes.
    pub(crate) async fn simhash_rows(
        &self,
        node_ids: &[NodeId],
    ) -> Result<Vec<SimHashRow>, HelixDbError> {
        if node_ids.is_empty() {
            return Ok(Vec::new());
        }
        let keys = node_ids
            .iter()
            .map(|node_id| {
                self.keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
                    self.keyspace.index_id(),
                    *node_id,
                )))
            })
            .collect::<Vec<_>>();
        Ok(self
            .multi_get_rows(&keys)
            .await?
            .into_iter()
            .map(|row| match row {
                None => SimHashRow::Missing,
                Some(value) => match decode_simhash(&value) {
                    Ok(bits) => SimHashRow::Present(SimHash::from_bits(bits)),
                    Err(_) => SimHashRow::Corrupt,
                },
            })
            .collect())
    }

    /// Reads at most `max_rows` routing entries from one inclusive order-code window.
    ///
    /// The range is relative to the typed directory prefix, so one object-store
    /// iterator can cover a contiguous SimHash block without fetching vectors.
    /// Every returned marker and key is validated because a directory-capable
    /// generation promises that this row family is complete and well formed.
    #[cfg(test)]
    pub(crate) async fn simhash_directory_window(
        &self,
        min_order_code: u64,
        max_order_code: u64,
        max_rows: usize,
    ) -> Result<Vec<SimHashDirectoryEntry>, HelixDbError> {
        self.simhash_directory_window_measured(min_order_code, max_order_code, max_rows, usize::MAX)
            .await
            .map(SimHashDirectoryWindow::into_entries)
    }

    /// Reads one directory window and measures every decoded physical byte.
    pub(crate) async fn simhash_directory_window_measured(
        &self,
        min_order_code: u64,
        max_order_code: u64,
        max_rows: usize,
        max_decoded_bytes: usize,
    ) -> Result<SimHashDirectoryWindow, HelixDbError> {
        if max_rows == 0 || max_decoded_bytes == 0 || min_order_code > max_order_code {
            return Ok(SimHashDirectoryWindow {
                entries: Vec::new(),
                decoded_bytes: 0,
            });
        }
        let prefix = self.keyspace.key(VectorKey::SimHashDirectoryPrefix(
            VectorSimHashDirectoryPrefixKey::new(self.keyspace.index_id()),
        ));
        let [lower, upper] = VectorSimHashDirectoryPrefixKey::order_code_window_bounds(
            min_order_code,
            max_order_code,
        );
        // Restricted search probes up to 64 of these windows per query. SlateDB
        // scans default to `cache_blocks: false`, which would refetch every
        // directory block from object storage on every query.
        let options = slatedb::config::ScanOptions {
            cache_blocks: true,
            ..slatedb::config::ScanOptions::default()
        };
        let mut rows = self
            .read
            .scan_prefix_with_options(
                &prefix,
                (
                    Bound::Included(Bytes::copy_from_slice(&lower)),
                    Bound::Included(Bytes::copy_from_slice(&upper)),
                ),
                &options,
            )
            .await?;
        let mut entries = Vec::with_capacity(max_rows.min(256));
        let mut decoded_bytes = 0_usize;
        while entries.len() < max_rows {
            let Some(row) = rows.next().await? else {
                break;
            };
            let row_bytes = row.key.len().checked_add(row.value.len()).ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "SimHash directory row-byte measurement overflowed usize".to_string(),
                )
            })?;
            let Some(next_decoded_bytes) = decoded_bytes.checked_add(row_bytes) else {
                return Err(HelixDbError::InvariantViolation(
                    "SimHash directory decoded-byte measurement overflowed usize".to_string(),
                ));
            };
            if next_decoded_bytes > max_decoded_bytes {
                break;
            }
            decoded_bytes = next_decoded_bytes;
            decode_simhash_directory_marker_v1(&row.value)?;
            let logical_key = self.keyspace.strip_physical_key(&row.key)?;
            let VectorKey::SimHashDirectory(key) = VectorKey::parse_from_slice(logical_key)? else {
                return Err(HelixDbError::InvariantViolation(
                    "SimHash directory scan returned another vector row family".to_string(),
                ));
            };
            entries.push(SimHashDirectoryEntry {
                order_code: key.order_code(),
                node_id: key.node_id(),
            });
        }
        Ok(SimHashDirectoryWindow {
            entries,
            decoded_bytes,
        })
    }

    /// Constructs the canonical vector token carried by one validated directory row.
    pub(crate) fn canonical_vector_key_from_directory(
        &self,
        entry: SimHashDirectoryEntry,
    ) -> CanonicalVectorRowKey {
        self.keyspace
            .canonical_vector_row_key(entry.node_id(), entry.order_code())
    }

    /// Reads one canonical vector payload through its opaque bound token.
    ///
    /// A token from another namespace is an invariant violation and is rejected
    /// before storage is accessed. Missing rows remain `None` so search and
    /// corruption-recovery policy stays with the owning caller.
    pub(crate) async fn canonical_vector_row(
        &self,
        key: &CanonicalVectorRowKey,
    ) -> Result<Option<Bytes>, HelixDbError> {
        if key.scope != self.keyspace.scope || key.index_id != self.keyspace.index_id {
            return Err(HelixDbError::InvariantViolation(
                "canonical vector row token belongs to another keyspace".to_string(),
            ));
        }
        self.read.get(&key.physical_key).await.map_err(Into::into)
    }

    /// Batch-reads canonical vector payloads while preserving token order.
    ///
    /// The method validates the complete batch before issuing I/O, preventing a
    /// mixed-index request from partially reading data. Callers may first sort
    /// with [`CanonicalVectorRowKey::physical_order`] to improve storage locality.
    pub(crate) async fn canonical_vector_rows(
        &self,
        keys: &[CanonicalVectorRowKey],
    ) -> Result<Vec<Option<Bytes>>, HelixDbError> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        if keys
            .iter()
            .any(|key| key.scope != self.keyspace.scope || key.index_id != self.keyspace.index_id)
        {
            return Err(HelixDbError::InvariantViolation(
                "canonical vector row batch contains another keyspace".to_string(),
            ));
        }
        let physical_keys = keys
            .iter()
            .map(|key| key.physical_key.clone())
            .collect::<Vec<_>>();
        self.multi_get_rows(&physical_keys).await
    }

    /// Reads one entry-candidate node-layer row as a closed typed state.
    pub(crate) async fn entry_candidate_layer(
        &self,
        node_id: NodeId,
    ) -> Result<EntryCandidateLayerRow, HelixDbError> {
        let key = self.keyspace.key(VectorKey::EntryCandidateNode(
            VectorEntryCandidateNodeKey::new(self.keyspace.index_id(), node_id),
        ));
        let Some(value) = self.read.get(key).await? else {
            return Ok(EntryCandidateLayerRow::Missing);
        };
        Ok(match decode_entry_candidate_layer(&value) {
            Ok(layer) => EntryCandidateLayerRow::Present(layer),
            Err(_) => EntryCandidateLayerRow::Corrupt,
        })
    }

    /// Starts the highest-layer-first sorted entry-candidate scan.
    pub(crate) async fn entry_candidates(&self) -> Result<EntryCandidateScan<'_>, HelixDbError> {
        let prefix = self.keyspace.key(VectorKey::EntryCandidatePrefix(
            VectorEntryCandidatePrefixKey::new(self.keyspace.index_id()),
        ));
        Ok(EntryCandidateScan {
            rows: self.read.scan_prefix(prefix, ..).await?,
            keyspace: self.keyspace,
        })
    }

    /// Loads every reverse locator targeting one node using one prefix scan.
    ///
    /// Parseable rows are grouped into sorted, deduplicated source lists.
    /// Every scanned key is retained privately for the deletion path so cleanup
    /// does not issue a second scan and preserves tolerant malformed-row removal.
    pub(crate) async fn reverse_sources_for_target(
        &self,
        target_node_id: NodeId,
    ) -> Result<ReverseSourcesForTarget, HelixDbError> {
        let prefix = self.keyspace.key(VectorKey::ReverseEdgePrefix(
            VectorReverseEdgePrefixKey::new(self.keyspace.index_id(), target_node_id),
        ));
        let mut rows = self.read.scan_prefix(prefix, ..).await?;
        let mut sources_by_layer = BTreeMap::<u16, BTreeSet<NodeId>>::new();
        let mut locator_keys = Vec::new();

        while let Some(row) = rows.next().await? {
            let logical_key = self.keyspace.strip_physical_key(&row.key)?;
            let Ok(VectorKey::ReverseEdge(locator)) = VectorKey::parse_from_slice(logical_key)
            else {
                locator_keys.push((row.key, None));
                continue;
            };
            if locator.target_node_id() != target_node_id {
                locator_keys.push((row.key, None));
                continue;
            }
            sources_by_layer
                .entry(locator.layer())
                .or_default()
                .insert(locator.source_node_id());
            locator_keys.push((row.key, Some((locator.layer(), locator.source_node_id()))));
        }

        Ok(ReverseSourcesForTarget {
            keyspace: self.keyspace.clone(),
            sources_by_layer: sources_by_layer
                .into_iter()
                .map(|(layer, sources)| (layer, sources.into_iter().collect()))
                .collect(),
            locator_keys,
        })
    }
}

/// Typed metadata writes in one measured vector transaction.
///
/// This wrapper preserves the transaction recorder's last-write-wins accounting
/// while keeping metadata keys and deployed value encoding inside storage.
pub(crate) struct VectorWriteRows<'a, 'txn> {
    write: &'a MeasuredVectorTransaction<'txn>,
    keyspace: &'a VectorRowKeyspace,
}

impl<'a, 'txn> VectorWriteRows<'a, 'txn> {
    /// Binds measured writes to one physical vector namespace.
    pub(crate) const fn new(
        write: &'a MeasuredVectorTransaction<'txn>,
        keyspace: &'a VectorRowKeyspace,
    ) -> Self {
        Self { write, keyspace }
    }

    /// Stages deletion of one token issued by this exact physical keyspace.
    pub(crate) fn delete_cleanup_row(&self, row: &VectorCleanupRow) -> Result<(), HelixDbError> {
        if !row.belongs_to(self.keyspace) {
            return Err(HelixDbError::InvariantViolation(
                "vector cleanup row belongs to another physical keyspace".to_string(),
            ));
        }
        self.write.delete(&row.physical_key)?;
        Ok(())
    }

    /// Returns whether the deployed metadata row already exists.
    pub(crate) async fn metadata_exists(&self) -> Result<bool, HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                self.keyspace.index_id(),
            )));
        Ok(self.write.get(key).await?.is_some())
    }

    /// Batch-reads layer-0 rows through the transaction's write view.
    pub(crate) async fn layer0_neighbor_rows(
        &self,
        node_ids: &[NodeId],
    ) -> Result<Vec<Option<Vec<NodeId>>>, HelixDbError> {
        VectorRows::new(self.write, self.keyspace)
            .layer0_neighbor_rows(node_ids)
            .await
    }

    /// Validates and stages the deployed metadata bytes unchanged.
    pub(crate) fn put_metadata(&self, metadata: &VectorIndexMetadata) -> Result<(), HelixDbError> {
        metadata.validated_state()?;
        let key = self
            .keyspace
            .key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
                self.keyspace.index_id(),
            )));
        self.write.put(key, encode_metadata(metadata))?;
        Ok(())
    }

    /// Encodes and stages one deployed layer-0 neighbor row unchanged.
    pub(crate) fn put_layer0_neighbors(
        &self,
        node_id: NodeId,
        neighbors: &[NodeId],
    ) -> Result<(), HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                self.keyspace.index_id(),
                node_id,
            )));
        self.write.put(key, encode_layer0_neighbors(neighbors))?;
        Ok(())
    }

    /// Deletes one deployed layer-0 neighbor row by typed node identity.
    pub(crate) fn delete_layer0_neighbors(&self, node_id: NodeId) -> Result<(), HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                self.keyspace.index_id(),
                node_id,
            )));
        self.write.delete(key)?;
        Ok(())
    }

    /// Stages deletion of one canonical payload in the measured transaction.
    ///
    /// Namespace validation happens before mutation staging, so a token cannot
    /// delete another index's row. Durability remains owned by the caller that
    /// commits the surrounding transaction.
    pub(crate) fn delete_canonical_vector(
        &self,
        key: &CanonicalVectorRowKey,
    ) -> Result<(), HelixDbError> {
        if key.scope != self.keyspace.scope || key.index_id != self.keyspace.index_id {
            return Err(HelixDbError::InvariantViolation(
                "canonical vector row token belongs to another write keyspace".to_string(),
            ));
        }
        self.write.delete(&key.physical_key)?;
        Ok(())
    }

    /// Stages one canonical payload in the measured transaction.
    ///
    /// The token proves the deployed key was constructed by this storage
    /// boundary; this method changes neither the key nor value codec. Durability
    /// remains owned by the caller that commits the surrounding transaction.
    pub(crate) fn put_canonical_vector(
        &self,
        key: &CanonicalVectorRowKey,
        value: Bytes,
    ) -> Result<(), HelixDbError> {
        if key.scope != self.keyspace.scope || key.index_id != self.keyspace.index_id {
            return Err(HelixDbError::InvariantViolation(
                "canonical vector row token belongs to another write keyspace".to_string(),
            ));
        }
        self.write.put_bytes(key.physical_key.clone(), value)?;
        Ok(())
    }

    /// Stages one deployed upper-layer payload used by hot graph traversal.
    ///
    /// The value is the unchanged encoded `Item`; only key construction moves
    /// behind this typed boundary. Durability remains owned by the caller that
    /// commits the surrounding measured transaction.
    pub(crate) fn put_upper_vector(
        &self,
        node_id: NodeId,
        value: Bytes,
    ) -> Result<(), HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::UpperVector(VectorUpperVectorKey::new(
                self.keyspace.index_id(),
                node_id,
            )));
        self.write.put_bytes(key, value)?;
        Ok(())
    }

    /// Encodes and stages one deployed upper-layer neighbor row unchanged.
    pub(crate) fn put_upper_neighbors(
        &self,
        layer: u16,
        node_id: NodeId,
        neighbors: &[NodeId],
    ) -> Result<(), HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(
                self.keyspace.index_id(),
                layer,
                node_id,
            )));
        self.write.put(key, encode_upper_neighbors(neighbors)?)?;
        Ok(())
    }

    /// Deletes one deployed upper-layer neighbor row by typed layer and node.
    pub(crate) fn delete_upper_neighbors(
        &self,
        layer: u16,
        node_id: NodeId,
    ) -> Result<(), HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(
                self.keyspace.index_id(),
                layer,
                node_id,
            )));
        self.write.delete(key)?;
        Ok(())
    }

    /// Deletes one deployed upper-vector hot row by typed node identity.
    pub(crate) fn delete_upper_vector(&self, node_id: NodeId) -> Result<(), HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::UpperVector(VectorUpperVectorKey::new(
                self.keyspace.index_id(),
                node_id,
            )));
        self.write.delete(key)?;
        Ok(())
    }

    /// Deletes one deployed SimHash row by typed node identity.
    pub(crate) fn delete_simhash(&self, node_id: NodeId) -> Result<(), HelixDbError> {
        let key = self.keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
            self.keyspace.index_id(),
            node_id,
        )));
        self.write.delete(key)?;
        Ok(())
    }

    /// Stages the versioned routing marker paired with one canonical vector row.
    pub(crate) fn put_simhash_directory_entry(
        &self,
        canonical_key: &CanonicalVectorRowKey,
    ) -> Result<(), HelixDbError> {
        if canonical_key.scope != self.keyspace.scope
            || canonical_key.index_id != self.keyspace.index_id
        {
            return Err(HelixDbError::InvariantViolation(
                "canonical vector row token belongs to another directory keyspace".to_string(),
            ));
        }
        let key = self
            .keyspace
            .key(VectorKey::SimHashDirectory(VectorSimHashDirectoryKey::new(
                self.keyspace.index_id(),
                canonical_key.order_code,
                canonical_key.node_id,
            )));
        self.write.put(key, encode_simhash_directory_marker_v1())?;
        Ok(())
    }

    /// Deletes the exact routing marker paired with one canonical vector row.
    pub(crate) fn delete_simhash_directory_entry(
        &self,
        canonical_key: &CanonicalVectorRowKey,
    ) -> Result<(), HelixDbError> {
        if canonical_key.scope != self.keyspace.scope
            || canonical_key.index_id != self.keyspace.index_id
        {
            return Err(HelixDbError::InvariantViolation(
                "canonical vector row token belongs to another directory keyspace".to_string(),
            ));
        }
        let key = self
            .keyspace
            .key(VectorKey::SimHashDirectory(VectorSimHashDirectoryKey::new(
                self.keyspace.index_id(),
                canonical_key.order_code,
                canonical_key.node_id,
            )));
        self.write.delete(key)?;
        Ok(())
    }

    /// Reads one writable entry-candidate node-layer row as a closed state.
    pub(crate) async fn entry_candidate_layer(
        &self,
        node_id: NodeId,
    ) -> Result<EntryCandidateLayerRow, HelixDbError> {
        VectorRows::new(self.write, self.keyspace)
            .entry_candidate_layer(node_id)
            .await
    }

    /// Starts the writable highest-layer-first candidate scan.
    pub(crate) async fn entry_candidates(&self) -> Result<EntryCandidateScan<'_>, HelixDbError> {
        let prefix = self.keyspace.key(VectorKey::EntryCandidatePrefix(
            VectorEntryCandidatePrefixKey::new(self.keyspace.index_id()),
        ));
        Ok(EntryCandidateScan {
            rows: self.write.scan_prefix(prefix, ..).await?,
            keyspace: self.keyspace,
        })
    }

    /// Loads typed reverse sources through this transaction's read view.
    pub(crate) async fn reverse_sources_for_target(
        &self,
        target_node_id: NodeId,
    ) -> Result<ReverseSourcesForTarget, HelixDbError> {
        VectorRows::new(self.write, self.keyspace)
            .reverse_sources_for_target(target_node_id)
            .await
    }

    /// Stages both deployed rows that represent one entry candidate.
    pub(crate) fn put_entry_candidate(
        &self,
        node_id: NodeId,
        layer: u16,
    ) -> Result<(), HelixDbError> {
        let sorted_key = self.keyspace.key(VectorKey::EntryCandidateSorted(
            VectorEntryCandidateKey::new(self.keyspace.index_id(), layer, node_id),
        ));
        self.write.put(sorted_key, encode_empty_marker())?;

        let node_key = self.keyspace.key(VectorKey::EntryCandidateNode(
            VectorEntryCandidateNodeKey::new(self.keyspace.index_id(), node_id),
        ));
        self.write
            .put(node_key, encode_entry_candidate_layer(layer))?;
        Ok(())
    }

    /// Deletes one known sorted candidate row by its typed identity.
    pub(crate) fn delete_entry_candidate_sorted(
        &self,
        node_id: NodeId,
        layer: u16,
    ) -> Result<(), HelixDbError> {
        let key = self.keyspace.key(VectorKey::EntryCandidateSorted(
            VectorEntryCandidateKey::new(self.keyspace.index_id(), layer, node_id),
        ));
        self.write.delete(key)?;
        Ok(())
    }

    /// Deletes the node-to-layer row for one candidate.
    pub(crate) fn delete_entry_candidate_node(&self, node_id: NodeId) -> Result<(), HelixDbError> {
        let key = self.keyspace.key(VectorKey::EntryCandidateNode(
            VectorEntryCandidateNodeKey::new(self.keyspace.index_id(), node_id),
        ));
        self.write.delete(key)?;
        Ok(())
    }

    /// Deletes a row yielded by this namespace's typed candidate scan.
    pub(crate) fn delete_scanned_entry_candidate(
        &self,
        candidate: &EntryCandidateRow<'_>,
    ) -> Result<(), HelixDbError> {
        if candidate.keyspace != self.keyspace {
            return Err(HelixDbError::InvariantViolation(
                "entry-candidate scan token belongs to another vector keyspace".to_string(),
            ));
        }
        self.write.delete(&candidate.physical_key)?;
        Ok(())
    }

    /// Stages one deployed reverse locator marker.
    pub(crate) fn put_reverse_locator(
        &self,
        target_node_id: NodeId,
        layer: u16,
        source_node_id: NodeId,
    ) -> Result<(), HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::ReverseEdge(VectorReverseEdgeKey::new(
                self.keyspace.index_id(),
                target_node_id,
                layer,
                source_node_id,
            )));
        self.write.put(key, encode_empty_marker())?;
        Ok(())
    }

    /// Deletes one reverse locator by its typed graph identity.
    pub(crate) fn delete_reverse_locator(
        &self,
        target_node_id: NodeId,
        layer: u16,
        source_node_id: NodeId,
    ) -> Result<(), HelixDbError> {
        let key = self
            .keyspace
            .key(VectorKey::ReverseEdge(VectorReverseEdgeKey::new(
                self.keyspace.index_id(),
                target_node_id,
                layer,
                source_node_id,
            )));
        self.write.delete(key)?;
        Ok(())
    }

    /// Deletes every locator token captured by a single target scan except
    /// those whose `(layer, source)` link `owned` claims.
    ///
    /// A claimed locator belongs to a pending neighbor-row transition, whose
    /// flush alone decides whether it stays. Malformed and foreign-target keys
    /// are always deleted.
    pub(crate) fn delete_reverse_sources(
        &self,
        sources: &ReverseSourcesForTarget,
        owned: impl Fn(u16, NodeId) -> bool,
    ) -> Result<(), HelixDbError> {
        if &sources.keyspace != self.keyspace {
            return Err(HelixDbError::InvariantViolation(
                "reverse-source cleanup belongs to another vector keyspace".to_string(),
            ));
        }
        for (key, link) in &sources.locator_keys {
            if link.is_some_and(|(layer, source)| owned(layer, source)) {
                continue;
            }
            self.write.delete(key)?;
        }
        Ok(())
    }

    /// Deletes every current-format row family owned by this vector namespace.
    ///
    /// The exhaustive lane list covers core, hot, and layer-0 keyspaces even
    /// when metadata is absent. Adding a new `VectorStorageLane` therefore
    /// requires updating its closed `ALL` set before cleanup can pass review.
    #[cfg(test)]
    pub(crate) async fn delete_all(&self) -> Result<(), HelixDbError> {
        for lane in VectorStorageLane::ALL {
            let prefix = self.keyspace.key(lane.prefix_key(self.keyspace.index_id()));
            let mut rows = self.write.scan_prefix(prefix, ..).await?;
            while let Some(row) = rows.next().await? {
                self.write.delete(&row.key)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector/storage.rs"]
mod contract_tests;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use slatedb::object_store::memory::InMemory;
    use slatedb::IsolationLevel;

    use super::*;
    use crate::encoding::keys::scope::TenantId;
    use crate::encoding::v2::keys::indexes::vector::VectorIndexMetadataKey;
    use crate::encoding::v2::values::indexes::vector::simhash::encode_simhash;

    pub(super) async fn database(label: &str) -> slatedb::Db {
        slatedb::Db::open(
            format!("vector-storage-{label}-{}", uuid::Uuid::new_v4()),
            Arc::new(InMemory::new()),
        )
        .await
        .expect("vector storage test database opens")
    }

    #[test]
    fn keyspace_preserves_legacy_bytes_and_rejects_cross_tenant_scan_keys() {
        let physical_name = "typed-row-keyspace";
        let index_id = index_id_from_name(physical_name);
        let logical_key = VectorKey::IndexMetadata(VectorIndexMetadataKey::new(index_id));
        let legacy = VectorRowKeyspace::new(physical_name.to_string(), DataScope::LegacyUnscoped);
        assert_eq!(legacy.physical_name(), physical_name);
        assert_eq!(legacy.index_id(), index_id);
        assert_eq!(legacy.key(logical_key), logical_key.to_bytes());

        let first_scope = DataScope::Tenant(TenantId::from_u128(1));
        let second_scope = DataScope::Tenant(TenantId::from_u128(2));
        let first = VectorRowKeyspace::new(physical_name.to_string(), first_scope);
        let second = VectorRowKeyspace::new(physical_name.to_string(), second_scope);
        let first_key = first.key(logical_key);
        let second_key = second.key(logical_key);

        assert_eq!(
            first.strip_physical_key(&first_key).unwrap(),
            logical_key.to_bytes()
        );
        assert!(first.strip_physical_key(&second_key).is_err());
    }

    #[test]
    fn canonical_keyspace_uses_allocated_id_without_name_hashing() {
        let physical_index_id = VectorPhysicalIndexId::new(42).unwrap();
        let keyspace = VectorRowKeyspace::from_allocated(
            "diagnostic-name-is-not-row-identity".to_string(),
            physical_index_id,
            DataScope::LegacyUnscoped,
        );
        assert_eq!(keyspace.index_id(), 42);
        assert_ne!(
            keyspace.index_id(),
            index_id_from_name(keyspace.physical_name())
        );
        assert_eq!(
            keyspace.key(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(42))),
            VectorKey::IndexMetadata(VectorIndexMetadataKey::new(42)).to_bytes()
        );
    }

    #[test]
    fn canonical_vector_tokens_preserve_deployed_bytes_and_physical_order() {
        let physical_name = "typed-row-keyspace";
        let keyspace = VectorRowKeyspace::new(physical_name.to_string(), DataScope::LegacyUnscoped);
        let first_node_id = 7;
        let first_order_code = 11;
        let second_node_id = 3;
        let second_order_code = 12;

        let first = keyspace.canonical_vector_row_key(first_node_id, first_order_code);
        let second = keyspace.canonical_vector_row_key(second_node_id, second_order_code);
        let deployed_first = keyspace.key(VectorKey::Vector(VectorItemKey::new(
            keyspace.index_id(),
            first_order_code,
            first_node_id,
        )));

        assert_eq!(first.physical_key, deployed_first);
        assert_eq!(
            first.physical_order(&second),
            first.physical_key.cmp(&second.physical_key)
        );
        assert_eq!(first.physical_order(&second), std::cmp::Ordering::Less);
    }

    /// Proves typed reads preserve absence and reject malformed row state.
    #[tokio::test]
    async fn typed_hot_rows_decode_without_exposing_physical_keys() {
        let db = slatedb::Db::open("typed-hot-vector-rows", Arc::new(InMemory::new()))
            .await
            .unwrap();
        let keyspace =
            VectorRowKeyspace::new("typed-hot-vector-rows".into(), DataScope::LegacyUnscoped);
        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        let valid_simhash = SimHash::from_bits(0x1234_5678_9abc_def0);
        txn.put(
            keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
                keyspace.index_id(),
                2,
            ))),
            encode_simhash(valid_simhash.bits()),
        )
        .unwrap();
        txn.put(
            keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
                keyspace.index_id(),
                3,
            ))),
            Bytes::from_static(b"invalid"),
        )
        .unwrap();
        txn.put(
            keyspace.key(VectorKey::UpperNeighbors(VectorUpperNeighborsKey::new(
                keyspace.index_id(),
                2,
                7,
            ))),
            encode_upper_neighbors(&[4, 9]).unwrap(),
        )
        .unwrap();
        txn.put(
            keyspace.key(VectorKey::UpperVector(VectorUpperVectorKey::new(
                keyspace.index_id(),
                7,
            ))),
            Bytes::from_static(b"item-payload"),
        )
        .unwrap();

        let rows = VectorRows::new(&txn, &keyspace);
        assert_eq!(
            rows.simhash_rows(&[1, 2, 3]).await.unwrap(),
            vec![
                SimHashRow::Missing,
                SimHashRow::Present(valid_simhash),
                SimHashRow::Corrupt,
            ]
        );
        assert_eq!(rows.upper_neighbors(2, 7).await.unwrap(), Some(vec![4, 9]));
        assert_eq!(rows.upper_neighbors(2, 8).await.unwrap(), None);
        assert_eq!(
            rows.upper_vector_rows(&[7, 8]).await.unwrap(),
            vec![Some(Bytes::from_static(b"item-payload")), None]
        );
        assert_eq!(
            rows.upper_vector_row(7).await.unwrap(),
            Some(Bytes::from_static(b"item-payload"))
        );
        txn.rollback();
    }

    /// Transaction reader that counts the `multi_get` calls one batch issues.
    struct CountingMultiGet<'a> {
        transaction: &'a slatedb::DbTransaction,
        multi_gets: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl DbReadOps for CountingMultiGet<'_> {
        async fn get_with_options<K: AsRef<[u8]> + Send>(
            &self,
            key: K,
            options: &slatedb::config::ReadOptions,
        ) -> Result<Option<Bytes>, slatedb::Error> {
            self.transaction.get_with_options(key, options).await
        }

        async fn multi_get_with_options<K>(
            &self,
            keys: &[K],
            options: &slatedb::config::ReadOptions,
        ) -> Result<Vec<Option<Bytes>>, slatedb::Error>
        where
            K: AsRef<[u8]> + Send + Sync,
        {
            self.multi_gets
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.transaction.multi_get_with_options(keys, options).await
        }

        async fn get_key_value_with_options<K: AsRef<[u8]> + Send>(
            &self,
            key: K,
            options: &slatedb::config::ReadOptions,
        ) -> Result<Option<slatedb::KeyValue>, slatedb::Error> {
            self.transaction
                .get_key_value_with_options(key, options)
                .await
        }

        async fn scan_with_options<T>(
            &self,
            range: T,
            options: &slatedb::config::ScanOptions,
        ) -> Result<slatedb::DbIterator, slatedb::Error>
        where
            T: slatedb::ByteRangeBounds + Send,
        {
            self.transaction.scan_with_options(range, options).await
        }
    }

    /// Proves the keyspace's batch policy alone decides how many `multi_get`
    /// calls one batch issues: a keyspace without a block cache reads SST
    /// filters and indexes once, while concurrent runs split a batch of HNSW
    /// size as well as a large one, and keep caller order and absence across
    /// run boundaries.
    #[tokio::test]
    async fn batch_read_policy_bounds_multi_gets_and_preserves_caller_order() {
        let db = slatedb::Db::open("concurrent-vector-rows", Arc::new(InMemory::new()))
            .await
            .unwrap();
        let keyspace =
            VectorRowKeyspace::new("concurrent-vector-rows".into(), DataScope::LegacyUnscoped);
        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        let present = |node_id: NodeId| !node_id.is_multiple_of(3);
        (1..=1_031)
            .filter(|node_id| present(*node_id))
            .for_each(|node_id| {
                txn.put(
                    keyspace.key(VectorKey::SimHash(VectorSimHashKey::new(
                        keyspace.index_id(),
                        node_id,
                    ))),
                    encode_simhash(node_id),
                )
                .unwrap();
            });

        // (batch length, most concurrent calls): 4-key runs up to 64 keys,
        // then runs that spread the batch over 16, capped at 32 keys.
        for (batch_len, concurrent_calls) in [(3, 1), (20, 5), (32, 8), (1_031, 33)] {
            // Descending order is the opposite of physical key order.
            let node_ids = (1..=batch_len).rev().collect::<Vec<NodeId>>();
            let expected = node_ids
                .iter()
                .map(|node_id| match present(*node_id) {
                    true => SimHashRow::Present(SimHash::from_bits(*node_id)),
                    false => SimHashRow::Missing,
                })
                .collect::<Vec<_>>();
            for (batch_reads, multi_gets) in [
                (BatchReads::Single, 1),
                (BatchReads::Concurrent, concurrent_calls),
            ] {
                let keyspace = keyspace.clone().with_batch_reads(batch_reads);
                let read = CountingMultiGet {
                    transaction: &txn,
                    multi_gets: std::sync::atomic::AtomicUsize::new(0),
                };
                let rows = VectorRows::new(&read, &keyspace)
                    .simhash_rows(&node_ids)
                    .await
                    .unwrap();
                assert_eq!(rows, expected, "{batch_reads:?} {batch_len}");
                // Concurrent runs are sized to the share of the process-wide
                // allowance free at the time, so tests running alongside can
                // only lower the count.
                let calls = read.multi_gets.load(std::sync::atomic::Ordering::Relaxed);
                assert!(
                    (1..=multi_gets).contains(&calls),
                    "{batch_reads:?} {batch_len}: {calls} calls"
                );
            }
        }
        txn.rollback();
    }

    /// Proves the batch-read policy never distinguishes namespaces: a cleanup
    /// token scanned through a concurrent handle is deleted through a
    /// single-fetch handle of the same namespace, while another scope's
    /// handle still rejects it.
    #[tokio::test]
    async fn batch_read_policy_is_not_part_of_keyspace_identity() {
        let db = database("keyspace-identity").await;
        let single = VectorRowKeyspace::new("keyspace-identity".into(), DataScope::LegacyUnscoped);
        let concurrent = single.clone().with_batch_reads(BatchReads::Concurrent);
        let foreign = VectorRowKeyspace::new(
            "keyspace-identity".into(),
            DataScope::Tenant(TenantId::from_u128(1)),
        );
        assert_eq!(single, concurrent);
        assert_ne!(single, foreign);
        db.put(
            single.key(VectorKey::SimHash(VectorSimHashKey::new(
                single.index_id(),
                1,
            ))),
            encode_simhash(1),
        )
        .await
        .unwrap();

        let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
        let row = VectorRows::new(&transaction, &concurrent)
            .cleanup_scan(VectorCleanupFrom::Start)
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .expect("the namespace holds one row");
        let write = MeasuredVectorTransaction::new(&transaction);
        assert!(matches!(
            VectorWriteRows::new(&write, &foreign).delete_cleanup_row(&row),
            Err(HelixDbError::InvariantViolation(_))
        ));
        VectorWriteRows::new(&write, &single)
            .delete_cleanup_row(&row)
            .expect("a token is valid for every handle of its namespace");
        transaction.commit().await.unwrap();

        assert!(VectorRows::new(&db, &single)
            .cleanup_scan(VectorCleanupFrom::Start)
            .await
            .unwrap()
            .next()
            .await
            .unwrap()
            .is_none());
        db.close().await.unwrap();
    }
}
