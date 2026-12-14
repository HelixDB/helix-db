//! SlateDB merge operator for Helix-owned keyspaces.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use bytes::Bytes;
use roaring::RoaringTreemap;
use serde::Serialize;
use slatedb::{MergeOperator, MergeOperatorError, MergeResult};

use crate::encoding::error::EncodingError;
use crate::encoding::keys::scope::DataScope;
#[cfg(test)]
use crate::encoding::v2::keys::indexes::vector::KEY_KIND_LAYER0_VEC_KS;
use crate::encoding::v2::keys::indexes::vector::{
    VectorLayer0NeighborsKey, VECTOR_HOT_KEYSPACE_PREFIX,
};
use crate::encoding::v2::keys::indexes::{IndexPrefix, PropertyIndexKey};
use crate::encoding::v2::keys::{DataKeyKind, KeyPrefix};
use crate::encoding::v2::keys::{ManagedIndexKey as V2Key, ScopedKey as V2ScopedKey};
use crate::encoding::v2::legacy::label_hash;
use crate::encoding::v2::legacy::merge_operands;
use crate::encoding::v2::values::indexes::operation_queue;
use crate::encoding::v2::values::indexes::SecondaryEqualityValue;
use crate::encoding::v2::values::{adjacency as edges, indexes::vector as vectors};
use crate::encoding::v2::values::{BitmapMembershipDelta, SecondaryEqualityBitmapValue};
use crate::encoding::NodeId;

const ADJACENCY_PREFIX: u8 = KeyPrefix::Adjacency.as_u8();
const PROPERTY_INDEX_PREFIX: u8 = KeyPrefix::PropertyIndex.as_u8();
const EDGE_PAIR_INDEX_PREFIX: u8 = KeyPrefix::EdgePairIndex.as_u8();
// Only a tenant envelope is ever stripped before dispatch: no unscoped key
// can start with its prefix.
const _: () = {
    let tenant = crate::encoding::v2::keys::scope::TENANT_KEY_PREFIX;
    assert!(
        tenant != ADJACENCY_PREFIX
            && tenant != PROPERTY_INDEX_PREFIX
            && tenant != EDGE_PAIR_INDEX_PREFIX
            && tenant != VECTOR_HOT_KEYSPACE_PREFIX
    );
};
/// How a bitmap row's stored value decodes, matching that row's readers.
///
/// Only the stored row differs: operands always decode strictly, and a
/// membership-delta frame is strict under both rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BitmapBase {
    /// Lifecycle-managed equality bitmaps and range presence rows: trailing
    /// bytes after the portable bitmap are rejected.
    Strict,
    /// Built-in membership rows (labels, built-in equality and edge pairs):
    /// readers decode the portable prefix and ignore the trailing bytes older
    /// rows carry, so the operator does too.
    PortablePrefix,
}

impl BitmapBase {
    fn decode(self, stored: &[u8]) -> Result<RoaringTreemap, MergeOperatorError> {
        match self {
            Self::Strict => SecondaryEqualityBitmapValue::decode(stored)
                .map(SecondaryEqualityBitmapValue::into_ids),
            Self::PortablePrefix => {
                SecondaryEqualityValue::decode(stored).map(SecondaryEqualityValue::into_ids)
            }
        }
        .map_err(merge_decode_error)
    }

    /// Allocation-free bound on [`Self::decode`] of `stored`.
    fn allocation_bound(self, stored: &[u8]) -> Result<usize, EncodingError> {
        Ok(match self {
            Self::Strict => SecondaryEqualityBitmapValue::prepare(stored)?.allocation_bound(),
            Self::PortablePrefix => SecondaryEqualityValue::prepare(stored)?.allocation_bound(),
        })
    }
}

#[derive(Debug, Clone)]
struct BitmapMergeOperator {
    base: BitmapBase,
}

impl BitmapMergeOperator {
    fn decode_operand(bytes: &[u8]) -> Result<BitmapMembershipDelta, MergeOperatorError> {
        if let Some(id) = merge_operands::decode_bitmap_add(bytes) {
            let mut delta = BitmapMembershipDelta::default();
            delta.add(id);
            return Ok(delta);
        }
        if let Some(delta) =
            BitmapMembershipDelta::decode_if_delta(bytes).map_err(merge_decode_error)?
        {
            return Ok(delta);
        }
        let decoded = SecondaryEqualityBitmapValue::decode(bytes).map_err(merge_decode_error)?;
        Ok(BitmapMembershipDelta::from_additions(decoded.into_ids()))
    }

    fn encode(bitmap: &RoaringTreemap) -> Result<Bytes, MergeOperatorError> {
        let mut bytes = Vec::new();
        bitmap
            .serialize_into(&mut bytes)
            .map_err(merge_decode_error)?;
        Ok(Bytes::from(bytes))
    }
}

impl MergeOperator for BitmapMergeOperator {
    fn merge(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operand: Bytes,
    ) -> Result<Bytes, MergeOperatorError> {
        let operand = Self::decode_operand(&operand)?;
        let Some(existing) = existing_value else {
            return Ok(operand.encode());
        };
        if let Some(mut delta) =
            BitmapMembershipDelta::decode_if_delta(&existing).map_err(merge_decode_error)?
        {
            delta.compose(&operand);
            return Ok(delta.encode());
        }
        let mut bitmap = self.base.decode(&existing)?;
        operand.apply_to(&mut bitmap);
        Self::encode(&bitmap)
    }

    fn merge_batch(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<Bytes, MergeOperatorError> {
        let mut delta = BitmapMembershipDelta::default();
        for operand in operands {
            delta.compose(&Self::decode_operand(operand)?);
        }
        let Some(existing) = existing_value else {
            return Ok(delta.encode());
        };
        if let Some(mut existing_delta) =
            BitmapMembershipDelta::decode_if_delta(&existing).map_err(merge_decode_error)?
        {
            existing_delta.compose(&delta);
            return Ok(existing_delta.encode());
        }
        let mut bitmap = self.base.decode(&existing)?;
        delta.apply_to(&mut bitmap);
        Self::encode(&bitmap)
    }

    fn merge_batch_with_base(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<MergeResult, MergeOperatorError> {
        let mut bitmap = existing_value
            .as_deref()
            .map(|existing| self.base.decode(existing))
            .transpose()?
            .unwrap_or_default();
        for operand in operands {
            Self::decode_operand(operand)?.apply_to(&mut bitmap);
        }
        if bitmap.is_empty() {
            Ok(MergeResult::Tombstone)
        } else {
            Self::encode(&bitmap).map(MergeResult::Value)
        }
    }

    fn validate_merge_with_base(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<(), MergeOperatorError> {
        if let Some(existing) = existing_value {
            self.base.decode(&existing)?;
        }
        for operand in operands {
            Self::decode_operand(operand)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
struct EdgeMergeOperator;

impl EdgeMergeOperator {
    fn decode_operand(
        operand: &[u8],
    ) -> Result<edges::AdjacencyMembershipDelta, MergeOperatorError> {
        if let Some(delta) =
            edges::AdjacencyMembershipDelta::decode_if_delta(operand).map_err(merge_decode_error)?
        {
            return Ok(delta);
        }
        if let Some(single) = merge_operands::EdgeDelta::decode(operand) {
            let mut delta = edges::AdjacencyMembershipDelta::default();
            match single {
                merge_operands::EdgeDelta::AddOut(node_id) => delta.add_out(node_id),
                merge_operands::EdgeDelta::RemoveOut(node_id) => delta.remove_out(node_id),
                merge_operands::EdgeDelta::AddIn(node_id) => delta.add_in(node_id),
                merge_operands::EdgeDelta::RemoveIn(node_id) => delta.remove_in(node_id),
                merge_operands::EdgeDelta::ResetOut => delta.reset_out(),
            }
            return Ok(delta);
        }
        if merge_operands::EdgeDelta::has_operation_byte(operand) {
            return Err(merge_decode_error("malformed adjacency delta"));
        }
        edges::decode_edges(operand)
            .map(|edges| edges::AdjacencyMembershipDelta::from_edges(&edges))
            .map_err(merge_decode_error)
    }
}

impl MergeOperator for EdgeMergeOperator {
    fn merge(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operand: Bytes,
    ) -> Result<Bytes, MergeOperatorError> {
        let operand = Self::decode_operand(&operand)?;
        let Some(existing) = existing_value else {
            return Ok(operand.encode());
        };
        if let Some(mut delta) = edges::AdjacencyMembershipDelta::decode_if_delta(&existing)
            .map_err(merge_decode_error)?
        {
            delta.compose(&operand);
            return Ok(delta.encode());
        }
        if merge_operands::EdgeDelta::has_operation_byte(&existing) {
            let mut delta = Self::decode_operand(&existing)?;
            delta.compose(&operand);
            return Ok(delta.encode());
        }
        let mut merged = edges::decode_edges(&existing).map_err(merge_decode_error)?;
        operand.apply_to(&mut merged);
        Ok(edges::encode_edges(&merged))
    }

    fn merge_batch(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<Bytes, MergeOperatorError> {
        let mut delta = edges::AdjacencyMembershipDelta::default();
        for operand in operands {
            delta.compose(&Self::decode_operand(operand)?);
        }
        let Some(existing) = existing_value else {
            return Ok(delta.encode());
        };
        if let Some(mut existing_delta) =
            edges::AdjacencyMembershipDelta::decode_if_delta(&existing)
                .map_err(merge_decode_error)?
        {
            existing_delta.compose(&delta);
            return Ok(existing_delta.encode());
        }
        if merge_operands::EdgeDelta::has_operation_byte(&existing) {
            let mut existing_delta = Self::decode_operand(&existing)?;
            existing_delta.compose(&delta);
            return Ok(existing_delta.encode());
        }
        let mut merged = edges::decode_edges(&existing).map_err(merge_decode_error)?;
        delta.apply_to(&mut merged);
        Ok(edges::encode_edges(&merged))
    }

    fn merge_batch_with_base(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<MergeResult, MergeOperatorError> {
        let mut merged = existing_value
            .as_deref()
            .map(edges::decode_edges)
            .transpose()
            .map_err(merge_decode_error)?
            .unwrap_or_default();
        for operand in operands {
            Self::decode_operand(operand)?.apply_to(&mut merged);
        }
        if merged.is_empty() {
            Ok(MergeResult::Tombstone)
        } else {
            Ok(MergeResult::Value(edges::encode_edges(&merged)))
        }
    }

    fn validate_merge_with_base(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<(), MergeOperatorError> {
        if let Some(existing) = existing_value {
            edges::decode_edges(&existing).map_err(merge_decode_error)?;
        }
        for operand in operands {
            Self::decode_operand(operand)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
struct Layer0State {
    neighbors: Vec<NodeId>,
    simhash_bits: Option<u64>,
}

#[derive(Debug, Clone, Default)]
struct Layer0NeighborMergeOperator;

impl Layer0NeighborMergeOperator {
    fn apply_delta(state: &mut Layer0State, delta: merge_operands::EdgeDelta) {
        match delta {
            merge_operands::EdgeDelta::AddOut(node_id) => {
                if let Err(index) = state.neighbors.binary_search(&node_id) {
                    state.neighbors.insert(index, node_id);
                }
            }
            merge_operands::EdgeDelta::RemoveOut(node_id) => {
                if let Ok(index) = state.neighbors.binary_search(&node_id) {
                    state.neighbors.remove(index);
                }
            }
            merge_operands::EdgeDelta::ResetOut => state.neighbors.clear(),
            merge_operands::EdgeDelta::AddIn(_) | merge_operands::EdgeDelta::RemoveIn(_) => {}
        }
    }

    fn apply_operand(state: &mut Layer0State, operand: &[u8]) -> Result<(), MergeOperatorError> {
        if let Some(simhash_bits) = merge_operands::decode_layer0_simhash_operand(operand) {
            state.simhash_bits = simhash_bits;
            return Ok(());
        }
        if let Some(delta) = merge_operands::EdgeDelta::decode(operand) {
            Self::apply_delta(state, delta);
            return Ok(());
        }

        let (neighbors, simhash_bits) =
            vectors::decode_layer0_neighbors_and_simhash(operand).map_err(merge_decode_error)?;
        state.neighbors = neighbors;
        if operand.first().copied() == Some(vectors::ENCODING_TYPE_LAYER0_RECORD) {
            state.simhash_bits = simhash_bits;
        }
        Ok(())
    }
}

impl MergeOperator for Layer0NeighborMergeOperator {
    fn merge(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operand: Bytes,
    ) -> Result<Bytes, MergeOperatorError> {
        let mut state = Layer0State::default();
        if let Some(existing) = existing_value {
            Self::apply_operand(&mut state, &existing)?;
        }
        Self::apply_operand(&mut state, &operand)?;
        Ok(vectors::encode_layer0_record(
            &state.neighbors,
            state.simhash_bits,
        ))
    }

    fn merge_batch(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<Bytes, MergeOperatorError> {
        let mut state = Layer0State::default();
        if let Some(existing) = existing_value {
            Self::apply_operand(&mut state, &existing)?;
        }
        for operand in operands.iter().rev() {
            Self::apply_operand(&mut state, operand)?;
        }
        Ok(vectors::encode_layer0_record(
            &state.neighbors,
            state.simhash_bits,
        ))
    }
}

/// Process-wide cost of one kind of operation-queue merge call.
///
/// SlateDB never hands a whole merge chain to one call: it folds raw operands
/// in batches of at most 100 without a base, then resolves only those batch
/// results against the base. No field measures merge-chain length.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
pub struct QueueMergeCost {
    /// Merge invocations that succeeded.
    pub merges: u64,
    /// Operands folded across those merges: raw operands for partial folds,
    /// batch results for resolutions.
    pub operands: u64,
    /// Largest operand count folded by one call: at most SlateDB's batch of
    /// 100 for partial folds, the batch count for resolutions.
    pub max_operands: u64,
    /// Encoded bytes read: the base value plus every operand. A resolution's
    /// operands are partial outputs, so summing both kinds double-counts them.
    pub input_bytes: u64,
    /// Encoded bytes produced (zero for an empty-queue tombstone).
    pub output_bytes: u64,
    /// Wall-clock nanoseconds spent merging.
    pub nanos: u64,
}

/// Process-wide operation-queue merge costs since process start.
///
/// Merges run wherever SlateDB folds operands (reads, flushes, and
/// compaction) in every database handle of the process. Queue writes stage
/// blind operands and never validate a merge. Counters are cumulative, so a
/// window is a difference of samples.
///
/// ```
/// let before = db::operation_queue_merge_stats();
/// let after = db::operation_queue_merge_stats();
/// assert!(after.partial.merges >= before.partial.merges);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
pub struct OperationQueueMergeStats {
    /// Folds without a known base: every read, flush, and compaction folds
    /// raw operands this way in batches of at most 100, and flushes and upper
    /// compactions also fold chains whose base is not yet known.
    pub partial: QueueMergeCost,
    /// Resolutions of batch results against a known base (reads, bottom
    /// compaction).
    pub resolved: QueueMergeCost,
}

/// Returns the process-wide operation-queue merge costs.
pub fn operation_queue_merge_stats() -> OperationQueueMergeStats {
    QUEUE_MERGES.stats()
}

struct QueueMergeCounters {
    merges: AtomicU64,
    operands: AtomicU64,
    max_operands: AtomicU64,
    input_bytes: AtomicU64,
    output_bytes: AtomicU64,
    nanos: AtomicU64,
}

impl QueueMergeCounters {
    const fn new() -> Self {
        Self {
            merges: AtomicU64::new(0),
            operands: AtomicU64::new(0),
            max_operands: AtomicU64::new(0),
            input_bytes: AtomicU64::new(0),
            output_bytes: AtomicU64::new(0),
            nanos: AtomicU64::new(0),
        }
    }

    fn record(&self, base: Option<&Bytes>, operands: &[Bytes], output: usize, started: Instant) {
        let input = base.map_or(0, Bytes::len) + operands.iter().map(Bytes::len).sum::<usize>();
        self.merges.fetch_add(1, Ordering::Relaxed);
        self.operands
            .fetch_add(operands.len() as u64, Ordering::Relaxed);
        self.max_operands
            .fetch_max(operands.len() as u64, Ordering::Relaxed);
        self.input_bytes.fetch_add(input as u64, Ordering::Relaxed);
        self.output_bytes
            .fetch_add(output as u64, Ordering::Relaxed);
        self.nanos.fetch_add(
            u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    fn load(&self) -> QueueMergeCost {
        QueueMergeCost {
            merges: self.merges.load(Ordering::Relaxed),
            operands: self.operands.load(Ordering::Relaxed),
            max_operands: self.max_operands.load(Ordering::Relaxed),
            input_bytes: self.input_bytes.load(Ordering::Relaxed),
            output_bytes: self.output_bytes.load(Ordering::Relaxed),
            nanos: self.nanos.load(Ordering::Relaxed),
        }
    }
}

/// Partial and resolved queue merge counters.
pub(crate) struct QueueMerges {
    partial: QueueMergeCounters,
    resolved: QueueMergeCounters,
}

impl QueueMerges {
    pub(crate) const fn new() -> Self {
        Self {
            partial: QueueMergeCounters::new(),
            resolved: QueueMergeCounters::new(),
        }
    }

    pub(crate) fn stats(&self) -> OperationQueueMergeStats {
        OperationQueueMergeStats {
            partial: self.partial.load(),
            resolved: self.resolved.load(),
        }
    }
}

/// Process-wide because merge operators are constructed per storage handle
/// while compaction and reads share the stored queues.
static QUEUE_MERGES: QueueMerges = QueueMerges::new();

tokio::task_local! {
    /// Queue keys whose stored history a resolution inside
    /// [`observe_empty_queue_resolutions`] found logically empty.
    static EMPTY_QUEUE_RESOLUTIONS: std::cell::RefCell<std::collections::BTreeSet<Bytes>>;
}

/// Runs `read` and returns, beside its output, every operation-queue key one
/// of its merge resolutions found logically empty: stored history (operands,
/// possibly over a resolved value) that cancels out, which a read returns as
/// absent.
///
/// # Contract
///
/// SlateDB resolves merges inside the read future that polls its iterators,
/// so a resolution counts only when `read` itself performs it: compactions
/// and other tasks' reads never do. A key the result names is present in
/// storage below every newer write `read` observed and resolves to the empty
/// queue there. A key read as absent because nothing is stored, or because
/// its newest entry is a tombstone, is never named. Were a future SlateDB
/// to resolve merges on another task, the result would only be empty, never
/// wrong.
pub(crate) async fn observe_empty_queue_resolutions<F: std::future::Future>(
    read: F,
) -> (F::Output, std::collections::BTreeSet<Bytes>) {
    EMPTY_QUEUE_RESOLUTIONS
        .scope(std::cell::RefCell::default(), async {
            let output = read.await;
            (
                output,
                EMPTY_QUEUE_RESOLUTIONS.with(std::cell::RefCell::take),
            )
        })
        .await
}

/// Immutable index-operation queue algebra.
///
/// Partial merges cancel each acknowledgement against its own enqueue and
/// keep the removals whose insert lies below them, and unconditional sets,
/// so an unresolved older base cannot defeat them; resolution against a
/// known base yields the ordered retained operations or a tombstone for the
/// empty queue.
struct OperationQueueMergeOperator {
    /// Cost counters: the process-wide set outside tests.
    merges: &'static QueueMerges,
}

impl Default for OperationQueueMergeOperator {
    fn default() -> Self {
        Self {
            merges: &QUEUE_MERGES,
        }
    }
}

impl OperationQueueMergeOperator {
    fn partial(
        &self,
        existing_value: Option<&Bytes>,
        operands: &[Bytes],
    ) -> Result<Bytes, MergeOperatorError> {
        let started = Instant::now();
        let merged =
            operation_queue::merge_partial(existing_value.map(|value| &value[..]), operands)
                .map_err(merge_decode_error)?;
        self.merges
            .partial
            .record(existing_value, operands, merged.len(), started);
        Ok(merged)
    }
}

impl MergeOperator for OperationQueueMergeOperator {
    fn merge(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        value: Bytes,
    ) -> Result<Bytes, MergeOperatorError> {
        self.partial(existing_value.as_ref(), std::slice::from_ref(&value))
    }

    fn merge_batch(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<Bytes, MergeOperatorError> {
        self.partial(existing_value.as_ref(), operands)
    }

    fn merge_batch_with_base(
        &self,
        key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<MergeResult, MergeOperatorError> {
        let started = Instant::now();
        let resolved = match operation_queue::merge_with_base(existing_value.as_deref(), operands)
            .map_err(merge_decode_error)?
        {
            operation_queue::QueueMergeResult::Value(value) => MergeResult::Value(value),
            operation_queue::QueueMergeResult::Empty => {
                // Outside an observed read there is nothing to record.
                let _ =
                    EMPTY_QUEUE_RESOLUTIONS.try_with(|keys| keys.borrow_mut().insert(key.clone()));
                MergeResult::Tombstone
            }
        };
        let output = match &resolved {
            MergeResult::Value(value) => value.len(),
            MergeResult::Tombstone => 0,
        };
        self.merges
            .resolved
            .record(existing_value.as_ref(), operands, output, started);
        Ok(resolved)
    }

    /// Validates without counting: queue writes stage blind operands, so only
    /// a checked merge a caller adds for a queue key reaches this.
    fn validate_merge_with_base(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<(), MergeOperatorError> {
        operation_queue::merge_with_base(existing_value.as_deref(), operands)
            .map(|_| ())
            .map_err(merge_decode_error)
    }
}

/// A merge-maintained membership row: its value is a base that membership
/// deltas merge into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MembershipRow {
    Bitmap(BitmapBase),
    Adjacency,
}

impl MembershipRow {
    /// Classifies `key` with the operator's own dispatch, or `None` for any
    /// row deltas never merge into. Range presence rows share the bitmap
    /// dispatch but hold empty values and never receive merges.
    ///
    /// The key is parsed once. Keys outside the membership prefixes, such as
    /// property rows, are rejected from their first bytes without a full parse.
    pub(crate) fn of(key: &[u8]) -> Option<Self> {
        match HelixMergeOperator::key_type(key) {
            MergeKeyType::Bitmap(base) => Some(Self::Bitmap(base)),
            MergeKeyType::Edge => Some(Self::Adjacency),
            MergeKeyType::Presence
            | MergeKeyType::Layer0
            | MergeKeyType::OperationQueue
            | MergeKeyType::Other => None,
        }
    }

    /// Allocation-free bound on [`Self::validate_base`] of `stored`. A value
    /// the bound rejects is rejected by the decoder too.
    pub(crate) fn base_allocation_bound(self, stored: &[u8]) -> Result<usize, EncodingError> {
        match self {
            Self::Bitmap(base) => base.allocation_bound(stored),
            Self::Adjacency => Ok(edges::prepare_edges(stored)?.allocation_bound()),
        }
    }

    /// Decodes `stored` exactly as the merge operator decodes this row's
    /// stored value, so a value that passes can always take a delta.
    pub(crate) fn validate_base(self, stored: &[u8]) -> Result<(), MergeOperatorError> {
        match self {
            Self::Bitmap(base) => base.decode(stored).map(drop),
            Self::Adjacency => edges::decode_edges(stored)
                .map(drop)
                .map_err(merge_decode_error),
        }
    }
}

/// Combined merge operator for durable Helix storage keyspaces.
pub(crate) struct HelixMergeOperator {
    edge: EdgeMergeOperator,
    /// Built-in membership rows.
    bitmap: BitmapMergeOperator,
    /// Lifecycle-managed equality bitmaps and range presence rows.
    strict_bitmap: BitmapMergeOperator,
    layer0: Layer0NeighborMergeOperator,
    operation_queue: OperationQueueMergeOperator,
}

impl Default for HelixMergeOperator {
    fn default() -> Self {
        Self {
            edge: EdgeMergeOperator,
            bitmap: BitmapMergeOperator {
                base: BitmapBase::PortablePrefix,
            },
            strict_bitmap: BitmapMergeOperator {
                base: BitmapBase::Strict,
            },
            layer0: Layer0NeighborMergeOperator,
            operation_queue: OperationQueueMergeOperator::default(),
        }
    }
}

impl HelixMergeOperator {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Counts queue merges into `merges` instead of the process-wide set, so
    /// a test observes only its own database's merges.
    #[cfg(test)]
    pub(crate) fn with_queue_merges(merges: &'static QueueMerges) -> Self {
        Self {
            operation_queue: OperationQueueMergeOperator { merges },
            ..Self::default()
        }
    }

    fn key_type(key: &[u8]) -> MergeKeyType {
        match V2Key::parse_data_from_slice(key) {
            Ok(V2Key::Data {
                kind: V2ScopedKey::SecondaryEqualityBitmap(_),
                ..
            }) => return MergeKeyType::Bitmap(BitmapBase::Strict),
            Ok(V2Key::Data {
                kind: V2ScopedKey::IndexOperationQueue(_),
                ..
            }) => return MergeKeyType::OperationQueue,
            Ok(_) | Err(_) => {}
        }
        let logical = logical_key(key);
        if VectorLayer0NeighborsKey::matches(logical) {
            return MergeKeyType::Layer0;
        }
        match logical.first().copied() {
            Some(prefix) if prefix == KeyPrefix::Adjacency.as_u8() => MergeKeyType::Edge,
            Some(prefix) if prefix == KeyPrefix::EdgePairIndex.as_u8() => {
                MergeKeyType::Bitmap(BitmapBase::PortablePrefix)
            }
            Some(prefix) if prefix == KeyPrefix::PropertyIndex.as_u8() => {
                // Every label row is a bitmap, so its index byte decides
                // without validating the label it carries, and only other rows
                // are parsed below. Retired hash-keyed rows keep merging until
                // the label identity cleanup deletes them; telling them apart
                // reads two bytes and the `$label` name hash, and allocates
                // nothing.
                if matches!(
                    IndexPrefix::from_slice(logical),
                    Ok(IndexPrefix::NodeLabel
                        | IndexPrefix::EdgeLabel
                        | IndexPrefix::EdgeLabelNeighbor(_))
                ) || label_hash::LegacyLabelScanPrefix::of(logical).is_some()
                {
                    return MergeKeyType::Bitmap(BitmapBase::PortablePrefix);
                }
                match DataKeyKind::parse_from_slice(logical) {
                    Ok(DataKeyKind::PropertyIndex(
                        PropertyIndexKey::Range(_)
                        | PropertyIndexKey::EdgeRange(_)
                        | PropertyIndexKey::GlobalEdgeRange(_),
                    )) => MergeKeyType::Presence,
                    Ok(DataKeyKind::PropertyIndex(_)) => {
                        MergeKeyType::Bitmap(BitmapBase::PortablePrefix)
                    }
                    Ok(_) | Err(_) => MergeKeyType::Other,
                }
            }
            _ => MergeKeyType::Other,
        }
    }
}

impl MergeOperator for HelixMergeOperator {
    fn merge(
        &self,
        key: &Bytes,
        existing_value: Option<Bytes>,
        operand: Bytes,
    ) -> Result<Bytes, MergeOperatorError> {
        match Self::key_type(key) {
            MergeKeyType::Edge => self.edge.merge(key, existing_value, operand),
            MergeKeyType::Bitmap(BitmapBase::PortablePrefix) => {
                self.bitmap.merge(key, existing_value, operand)
            }
            MergeKeyType::Bitmap(BitmapBase::Strict) | MergeKeyType::Presence => {
                self.strict_bitmap.merge(key, existing_value, operand)
            }
            MergeKeyType::Layer0 => self.layer0.merge(key, existing_value, operand),
            MergeKeyType::OperationQueue => {
                self.operation_queue.merge(key, existing_value, operand)
            }
            MergeKeyType::Other => Ok(operand),
        }
    }

    fn merge_batch(
        &self,
        key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<Bytes, MergeOperatorError> {
        match Self::key_type(key) {
            MergeKeyType::Edge => self.edge.merge_batch(key, existing_value, operands),
            MergeKeyType::Bitmap(BitmapBase::PortablePrefix) => {
                self.bitmap.merge_batch(key, existing_value, operands)
            }
            MergeKeyType::Bitmap(BitmapBase::Strict) | MergeKeyType::Presence => self
                .strict_bitmap
                .merge_batch(key, existing_value, operands),
            MergeKeyType::Layer0 => self.layer0.merge_batch(key, existing_value, operands),
            MergeKeyType::OperationQueue => {
                self.operation_queue
                    .merge_batch(key, existing_value, operands)
            }
            MergeKeyType::Other => operands
                .first()
                .cloned()
                .or(existing_value)
                .ok_or(MergeOperatorError::EmptyBatch),
        }
    }

    fn merge_batch_with_base(
        &self,
        key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<MergeResult, MergeOperatorError> {
        match Self::key_type(key) {
            MergeKeyType::Edge => self
                .edge
                .merge_batch_with_base(key, existing_value, operands),
            MergeKeyType::Bitmap(BitmapBase::PortablePrefix) => {
                self.bitmap
                    .merge_batch_with_base(key, existing_value, operands)
            }
            MergeKeyType::Bitmap(BitmapBase::Strict) | MergeKeyType::Presence => self
                .strict_bitmap
                .merge_batch_with_base(key, existing_value, operands),
            MergeKeyType::Layer0 => self
                .layer0
                .merge_batch(key, existing_value, operands)
                .map(MergeResult::Value),
            MergeKeyType::OperationQueue => {
                self.operation_queue
                    .merge_batch_with_base(key, existing_value, operands)
            }
            MergeKeyType::Other => operands
                .first()
                .cloned()
                .or(existing_value)
                .map(MergeResult::Value)
                .ok_or(MergeOperatorError::EmptyBatch),
        }
    }

    fn validate_merge_with_base(
        &self,
        key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<(), MergeOperatorError> {
        match Self::key_type(key) {
            MergeKeyType::Edge => self
                .edge
                .validate_merge_with_base(key, existing_value, operands),
            MergeKeyType::Bitmap(BitmapBase::PortablePrefix) => self
                .bitmap
                .validate_merge_with_base(key, existing_value, operands),
            MergeKeyType::Bitmap(BitmapBase::Strict) | MergeKeyType::Presence => self
                .strict_bitmap
                .validate_merge_with_base(key, existing_value, operands),
            MergeKeyType::Layer0 => {
                self.layer0
                    .validate_merge_with_base(key, existing_value, operands)
            }
            MergeKeyType::OperationQueue => {
                self.operation_queue
                    .validate_merge_with_base(key, existing_value, operands)
            }
            MergeKeyType::Other => operands
                .first()
                .or(existing_value.as_ref())
                .map(|_| ())
                .ok_or(MergeOperatorError::EmptyBatch),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MergeKeyType {
    Edge,
    Bitmap(BitmapBase),
    /// Range presence rows share the property-index prefix and the strict
    /// bitmap dispatch, but hold empty values and never receive merges.
    Presence,
    Layer0,
    OperationQueue,
    Other,
}

/// The dispatchable logical key: the key without its tenant envelope when the
/// enveloped key carries a merge-maintained prefix, otherwise the key itself.
///
/// Only an enveloped key (`TENANT_KEY_PREFIX`, which no logical prefix shares)
/// can be stripped, so no unscoped key needs parsing here; classification in
/// [`HelixMergeOperator::key_type`] parses a key at most once.
fn logical_key(key: &[u8]) -> &[u8] {
    match DataScope::strip_tenant_envelope(key) {
        Some((_, logical))
            if matches!(
                logical.first().copied(),
                Some(
                    ADJACENCY_PREFIX
                        | VECTOR_HOT_KEYSPACE_PREFIX
                        | PROPERTY_INDEX_PREFIX
                        | EDGE_PAIR_INDEX_PREFIX
                )
            ) =>
        {
            logical
        }
        Some(_) | None => key,
    }
}

fn merge_decode_error(error: impl std::fmt::Display) -> MergeOperatorError {
    MergeOperatorError::Callback {
        message: error.to_string(),
    }
}

#[cfg(test)]
mod tests;
