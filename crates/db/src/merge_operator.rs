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
const METADATA_PREFIX: u8 = KeyPrefix::Metadata.as_u8();
// Only a tenant envelope is ever stripped before dispatch: no unscoped key
// can start with its prefix.
const _: () = {
    let tenant = crate::encoding::v2::keys::scope::TENANT_KEY_PREFIX;
    assert!(
        tenant != ADJACENCY_PREFIX
            && tenant != PROPERTY_INDEX_PREFIX
            && tenant != EDGE_PAIR_INDEX_PREFIX
            && tenant != METADATA_PREFIX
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

/// Folds metadata counter operands into a signed sum.
///
/// SlateDB folds a run of operands without its base and stages the result as
/// one more operand, so a fold must keep a negative sum: flooring it there
/// would drop the decrements before they meet the stored count. Only
/// [`MergeOperator::merge_batch_with_base`], which resolves a run against the
/// row's whole history, floors the count at zero.
///
/// Sums saturate at the `i64` bounds.
#[derive(Debug, Clone, Default)]
struct CounterMergeOperator;

impl CounterMergeOperator {
    fn sum(existing_value: Option<&[u8]>, operands: &[Bytes]) -> i64 {
        operands
            .iter()
            .map(|operand| merge_operands::decode_counter(operand))
            .fold(
                existing_value
                    .map(merge_operands::decode_counter)
                    .unwrap_or_default(),
                i64::saturating_add,
            )
    }
}

impl MergeOperator for CounterMergeOperator {
    fn merge(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operand: Bytes,
    ) -> Result<Bytes, MergeOperatorError> {
        Ok(merge_operands::encode_counter(Self::sum(
            existing_value.as_deref(),
            std::slice::from_ref(&operand),
        )))
    }

    fn merge_batch(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<Bytes, MergeOperatorError> {
        Ok(merge_operands::encode_counter(Self::sum(
            existing_value.as_deref(),
            operands,
        )))
    }

    fn merge_batch_with_base(
        &self,
        _key: &Bytes,
        existing_value: Option<Bytes>,
        operands: &[Bytes],
    ) -> Result<MergeResult, MergeOperatorError> {
        Ok(MergeResult::Value(merge_operands::encode_counter(
            Self::sum(existing_value.as_deref(), operands).max(0),
        )))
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
            | MergeKeyType::Counter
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
    counter: CounterMergeOperator,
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
            counter: CounterMergeOperator,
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
            Some(prefix) if prefix == KeyPrefix::Metadata.as_u8() => MergeKeyType::Counter,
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
            MergeKeyType::Counter => self.counter.merge(key, existing_value, operand),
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
            MergeKeyType::Counter => self.counter.merge_batch(key, existing_value, operands),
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
            MergeKeyType::Counter => {
                self.counter
                    .merge_batch_with_base(key, existing_value, operands)
            }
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
            MergeKeyType::Counter => {
                self.counter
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
    Counter,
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
                        | METADATA_PREFIX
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
mod tests {
    use std::io::Cursor;
    use std::sync::Arc;

    use slatedb::object_store::memory::InMemory;

    use super::*;
    use crate::encoding::indexes::range::RangeIndexDirection;
    use crate::encoding::v2::keys::scope::{DataScope, TenantId};
    use crate::encoding::v2::keys::{
        AdjacencyKey, DataKey, DataKeyKind, EdgePairIndexKey, NodePropertyKey,
    };
    use crate::encoding::v2::keys::{
        CanonicalSecondaryValue, PartitionFingerprint, SecondaryEntryKey, SecondaryEntryLane,
        SecondaryEqualityBitmapKey, TextManifestRootKey, VectorPartitionMappingKey,
    };
    use crate::encoding::v2::values::property::equality_index_value::{
        project_equality_value, EqualityValueProjection,
    };
    use crate::index_lifecycle::{IndexElementKind, IndexEntityId, IndexGenerationId, IndexId};

    fn v4_bitmap_key(scope: DataScope) -> Bytes {
        let EqualityValueProjection::Indexed(value) = project_equality_value(
            &crate::encoding::property::property_value::PropertyValue::String("shared".to_string()),
        ) else {
            panic!("string equality value is indexable");
        };
        V2Key::Data {
            scope,
            kind: V2ScopedKey::SecondaryEqualityBitmap(
                SecondaryEqualityBitmapKey::try_new(
                    IndexId::new(7).unwrap(),
                    IndexGenerationId::new(9).unwrap(),
                    IndexElementKind::Node,
                    value,
                )
                .unwrap(),
            ),
        }
        .to_bytes()
    }

    fn portable_bitmap(ids: impl IntoIterator<Item = u64>) -> Bytes {
        BitmapMergeOperator::encode(&RoaringTreemap::from_iter(ids))
            .expect("bitmap fixture encodes")
    }

    fn decode_bitmap(bytes: Bytes) -> Vec<u64> {
        SecondaryEqualityBitmapValue::decode(&bytes)
            .expect("merged bitmap decodes")
            .into_ids()
            .iter()
            .collect()
    }

    #[test]
    fn edge_merge_batch_applies_oldest_to_newest() {
        let key = DataKey::Data {
            scope: crate::encoding::keys::scope::DataScope::LegacyUnscoped,
            kind: DataKeyKind::Adjacency(AdjacencyKey::new(1)),
        }
        .to_bytes();
        let operator = HelixMergeOperator::new();
        let merged = operator
            .merge_batch(
                &key,
                None,
                &[
                    merge_operands::EdgeDelta::AddOut(7).encode(),
                    merge_operands::EdgeDelta::RemoveOut(5).encode(),
                    merge_operands::EdgeDelta::AddOut(5).encode(),
                ],
            )
            .expect("merge succeeds");
        let edges = edges::decode_edges(&merged).expect("edges decode");
        assert_eq!(edges.iter_out().collect::<Vec<_>>(), vec![5, 7]);
    }

    #[test]
    fn bitmap_merge_preserves_base_and_deduplicates_additions() {
        let key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(1, 3)),
        }
        .to_bytes();
        let mut base = RoaringTreemap::new();
        base.insert(41);
        let base = BitmapMergeOperator::encode(&base).expect("base bitmap encodes");
        let operator = HelixMergeOperator::new();

        let merged = operator
            .merge_batch(
                &key,
                None,
                &[
                    base,
                    merge_operands::encode_bitmap_add(42),
                    merge_operands::encode_bitmap_add(42),
                ],
            )
            .expect("bitmap operands merge");
        assert_eq!(decode_bitmap(merged), vec![41, 42]);
    }

    #[test]
    fn bitmap_delta_preserves_removals_across_intermediate_merge_batches() {
        let key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(1, 3)),
        }
        .to_bytes();
        let operator = HelixMergeOperator::new();
        let mut older = BitmapMembershipDelta::default();
        older.remove(1);
        older.add(3);
        let mut newer = BitmapMembershipDelta::default();
        newer.remove(2);
        newer.add(4);
        let intermediate = operator
            .merge_batch(&key, None, &[older.encode(), newer.encode()])
            .expect("intermediate bitmap delta merges");
        assert!(BitmapMembershipDelta::decode_if_delta(&intermediate)
            .unwrap()
            .is_some());

        let resolved = operator
            .merge_batch_with_base(&key, Some(portable_bitmap([1, 2, 5])), &[intermediate])
            .expect("intermediate bitmap delta resolves against its base");
        let MergeResult::Value(resolved) = resolved else {
            panic!("non-empty bitmap resolves to a value")
        };
        assert_eq!(decode_bitmap(resolved), vec![3, 4, 5]);

        let mut remove_last = BitmapMembershipDelta::default();
        remove_last.remove(9);
        assert_eq!(
            operator
                .merge_batch_with_base(&key, Some(portable_bitmap([9])), &[remove_last.encode()],)
                .unwrap(),
            MergeResult::Tombstone
        );
    }

    #[test]
    fn shared_row_validation_matches_full_resolution_acceptance() {
        let bitmap_key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(1, 3)),
        }
        .to_bytes();
        let adjacency_key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::Adjacency(AdjacencyKey::new(1)),
        }
        .to_bytes();
        let operator = HelixMergeOperator::new();

        let mut bitmap_delta = BitmapMembershipDelta::default();
        bitmap_delta.remove(1);
        bitmap_delta.add(2);
        let bitmap_operand = bitmap_delta.encode();
        let malformed_bitmap_delta = Bytes::copy_from_slice(b"HLXRBM2\0");
        for (base, operand) in [
            (Some(portable_bitmap([1, 3])), bitmap_operand.clone()),
            (None, bitmap_operand),
            (Some(Bytes::from_static(b"corrupt")), portable_bitmap([2])),
            (Some(portable_bitmap([1])), malformed_bitmap_delta),
        ] {
            assert_eq!(
                operator
                    .validate_merge_with_base(
                        &bitmap_key,
                        base.clone(),
                        std::slice::from_ref(&operand),
                    )
                    .is_ok(),
                operator
                    .merge_batch_with_base(&bitmap_key, base, std::slice::from_ref(&operand))
                    .is_ok(),
            );
        }

        let mut base_edges = edges::Edges::new();
        base_edges.add_out(1);
        let mut adjacency_delta = edges::AdjacencyMembershipDelta::default();
        adjacency_delta.remove_out(1);
        adjacency_delta.add_in(2);
        let adjacency_operand = adjacency_delta.encode();
        let malformed_adjacency_delta = Bytes::copy_from_slice(b"HLXADJ2\0");
        for (base, operand) in [
            (
                Some(edges::encode_edges(&base_edges)),
                adjacency_operand.clone(),
            ),
            (None, adjacency_operand),
            (
                Some(Bytes::from_static(b"corrupt")),
                edges::AdjacencyMembershipDelta::default().encode(),
            ),
            (
                Some(edges::encode_edges(&base_edges)),
                malformed_adjacency_delta,
            ),
        ] {
            assert_eq!(
                operator
                    .validate_merge_with_base(
                        &adjacency_key,
                        base.clone(),
                        std::slice::from_ref(&operand),
                    )
                    .is_ok(),
                operator
                    .merge_batch_with_base(&adjacency_key, base, std::slice::from_ref(&operand))
                    .is_ok(),
            );
        }
    }

    /// Every membership row accepts exactly the stored values the operator can
    /// merge a delta into, and the allocation-free bound never admits a value
    /// the decoder rejects. Presence and property rows are not membership rows.
    #[test]
    fn membership_rows_accept_exactly_the_bases_the_operator_resolves() {
        use crate::encoding::indexes::{equality, label, range};
        use std::borrow::Cow;

        let property = crate::encoding::indexes::hash_property_name("status");
        let value = crate::encoding::indexes::hash_property_value("shared");
        let membership = [
            PropertyIndexKey::Equality(equality::EqualityIndexKey::new(property, value)),
            PropertyIndexKey::EdgeEquality(equality::EdgeEqualityIndexKey::new(
                equality::EdgeDirection::Out,
                1,
                property,
                value,
            )),
            PropertyIndexKey::NodeLabel(label::NodeLabelKey::new(
                label::LabelIdentity::new("shared").unwrap(),
            )),
            PropertyIndexKey::EdgeLabel(label::EdgeLabelKey::new(
                label::LabelIdentity::new("shared").unwrap(),
            )),
            PropertyIndexKey::EdgeLabelNeighbor(label::EdgeLabelNeighborKey::new(
                crate::encoding::indexes::EdgeDirection::In,
                1,
                label::LabelIdentity::new("shared").unwrap(),
            )),
            PropertyIndexKey::GlobalEdgeEquality(equality::GlobalEdgeEqualityIndexKey::new(
                property, value,
            )),
        ];
        let presence = [
            PropertyIndexKey::Range(range::RangeIndexKey::new(
                RangeIndexDirection::Asc,
                property,
                Cow::Borrowed("shared"),
                1,
            )),
            PropertyIndexKey::EdgeRange(range::EdgeRangeIndexKey::new(
                crate::encoding::indexes::EdgeDirection::Out,
                range::EdgeRangeIndexDirection::Desc,
                1,
                property,
                Cow::Borrowed("shared"),
                2,
            )),
            PropertyIndexKey::GlobalEdgeRange(range::GlobalEdgeRangeIndexKey::new(
                RangeIndexDirection::Desc,
                property,
                Cow::Borrowed("shared"),
                2,
            )),
        ];
        let mut edges = edges::Edges::new();
        edges.add_out(1);
        edges.add_in(2);
        let mut bitmap_delta = BitmapMembershipDelta::default();
        bitmap_delta.add(1);
        bitmap_delta.remove(2);
        let mut adjacency_delta = edges::AdjacencyMembershipDelta::default();
        adjacency_delta.add_out(3);
        let trailing = |bytes: Bytes| Bytes::from([&bytes[..], &[0xFF]].concat());
        let values = [
            portable_bitmap([1, 2]),
            bitmap_delta.encode(),
            merge_operands::encode_bitmap_add(1),
            edges::encode_edges(&edges),
            adjacency_delta.encode(),
            Bytes::new(),
            trailing(portable_bitmap([1])),
            trailing(bitmap_delta.encode()),
            trailing(edges::encode_edges(&edges)),
            trailing(adjacency_delta.encode()),
            Bytes::from_static(b"corrupt"),
        ];
        let operator = HelixMergeOperator::new();
        for scope in [
            DataScope::LegacyUnscoped,
            DataScope::Tenant(TenantId::from_u128(7)),
        ] {
            let built_in = membership
                .iter()
                .map(|key| {
                    DataKey::Data {
                        scope,
                        kind: DataKeyKind::PropertyIndex(key.clone()),
                    }
                    .to_bytes()
                })
                .chain([DataKey::Data {
                    scope,
                    kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(1, 2)),
                }
                .to_bytes()])
                // Retired hash-keyed label rows, which only the legacy codec builds.
                .chain(
                    [
                        label_hash::LegacyEdgeLabelKey::for_label("shared").to_bytes(),
                        label_hash::LegacyEdgeLabelNeighborKey::for_label(
                            crate::encoding::indexes::EdgeDirection::In,
                            1,
                            "shared",
                        )
                        .to_bytes(),
                    ]
                    .map(|logical| DataKey::data_prefix(scope, logical)),
                )
                .map(|key| {
                    (
                        key,
                        MembershipRow::Bitmap(BitmapBase::PortablePrefix),
                        merge_operands::encode_bitmap_add(9),
                    )
                });
            let rows = built_in.chain([
                (
                    v4_bitmap_key(scope),
                    MembershipRow::Bitmap(BitmapBase::Strict),
                    merge_operands::encode_bitmap_add(9),
                ),
                (
                    DataKey::Data {
                        scope,
                        kind: DataKeyKind::Adjacency(AdjacencyKey::new(1)),
                    }
                    .to_bytes(),
                    MembershipRow::Adjacency,
                    adjacency_delta.encode(),
                ),
            ]);
            for (key, expected, operand) in rows {
                let row = MembershipRow::of(&key);
                assert_eq!(row, Some(expected), "{key:?}");
                let row = row.unwrap();
                let (mut accepted, mut rejected) = (0, 0);
                for value in &values {
                    let valid = row.validate_base(value).is_ok();
                    assert_eq!(
                        valid,
                        operator
                            .merge_batch_with_base(
                                &key,
                                Some(value.clone()),
                                std::slice::from_ref(&operand),
                            )
                            .is_ok(),
                        "{key:?} {value:?}"
                    );
                    if row.base_allocation_bound(value).is_ok() {
                        assert!(valid, "{key:?} bounded an undecodable {value:?}");
                    }
                    accepted += usize::from(valid);
                    rejected += usize::from(!valid);
                }
                assert!(accepted > 0 && rejected > 0, "{key:?}");
            }
            let unmerged = presence
                .iter()
                .map(|key| {
                    DataKey::Data {
                        scope,
                        kind: DataKeyKind::PropertyIndex(key.clone()),
                    }
                    .to_bytes()
                })
                .chain([DataKey::Data {
                    scope,
                    kind: DataKeyKind::NodeProperty(NodePropertyKey::new(1)),
                }
                .to_bytes()]);
            for key in unmerged {
                assert_eq!(MembershipRow::of(&key), None, "{key:?}");
            }
        }
    }

    /// Built-in bitmap rows decode their stored value as readers do: a
    /// trailing suffix after the portable bitmap is ignored. Valid rows merge
    /// to exactly the bytes the strict decode produced; operands, delta frames
    /// and malformed rows still fail; managed V4 rows stay strict.
    #[test]
    fn built_in_bitmap_rows_ignore_trailing_bytes_only_on_the_stored_row() {
        let key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(1, 3)),
        }
        .to_bytes();
        let operator = HelixMergeOperator::new();
        // The pre-change decode of these rows, for byte comparison.
        let strict = BitmapMergeOperator {
            base: BitmapBase::Strict,
        };
        let mut runs = roaring::RoaringBitmap::from_iter(0..10_000);
        runs.optimize();
        let mut delta = BitmapMembershipDelta::default();
        delta.add(5);
        delta.remove(1);
        let valid_rows = [
            portable_bitmap([]),
            portable_bitmap([1, 3, u64::MAX]),
            portable_bitmap((0..20_000).map(|id| id * 2)),
            portable_bitmap([1 << 32, 1 << 48, 7]),
            BitmapMergeOperator::encode(&RoaringTreemap::from_bitmaps([(0, runs)])).unwrap(),
            delta.encode(),
        ];
        let mut operand_delta = BitmapMembershipDelta::default();
        operand_delta.add(2);
        operand_delta.remove(3);
        let operands = [
            merge_operands::encode_bitmap_add(9),
            operand_delta.encode(),
            portable_bitmap([4, 5]),
        ];
        let suffix = |row: &Bytes| Bytes::from([&row[..], b"deployed trailing bytes"].concat());
        for row in &valid_rows {
            for operand in &operands {
                let expected = (
                    strict
                        .merge(&key, Some(row.clone()), operand.clone())
                        .unwrap(),
                    strict
                        .merge_batch(&key, Some(row.clone()), std::slice::from_ref(operand))
                        .unwrap(),
                    strict
                        .merge_batch_with_base(
                            &key,
                            Some(row.clone()),
                            std::slice::from_ref(operand),
                        )
                        .unwrap(),
                );
                let merged = |stored: &Bytes| {
                    (
                        operator.merge(&key, Some(stored.clone()), operand.clone()),
                        operator.merge_batch(
                            &key,
                            Some(stored.clone()),
                            std::slice::from_ref(operand),
                        ),
                        operator.merge_batch_with_base(
                            &key,
                            Some(stored.clone()),
                            std::slice::from_ref(operand),
                        ),
                    )
                };
                let (merge, batch, with_base) = merged(row);
                assert_eq!(
                    (merge.unwrap(), batch.unwrap(), with_base.unwrap()),
                    expected,
                    "valid row {row:?}"
                );
                operator
                    .validate_merge_with_base(
                        &key,
                        Some(row.clone()),
                        std::slice::from_ref(operand),
                    )
                    .unwrap();
                if delta.encode() == row {
                    // Delta framing stays strict on the stored row.
                    let (merge, batch, with_base) = merged(&suffix(row));
                    assert!(merge.is_err() && batch.is_err() && with_base.is_err());
                    continue;
                }
                // A suffixed portable row merges to the same bytes as without it.
                let (merge, batch, with_base) = merged(&suffix(row));
                assert_eq!(
                    (merge.unwrap(), batch.unwrap(), with_base.unwrap()),
                    expected,
                    "suffixed row {row:?}"
                );
                operator
                    .validate_merge_with_base(
                        &key,
                        Some(suffix(row)),
                        std::slice::from_ref(operand),
                    )
                    .unwrap();
                // The strict rule still refuses it, as managed V4 rows do.
                assert!(strict
                    .validate_merge_with_base(
                        &key,
                        Some(suffix(row)),
                        std::slice::from_ref(operand)
                    )
                    .is_err());
            }
        }
        let mut bad_cookie = portable_bitmap([1]).to_vec();
        bad_cookie[12] ^= 0xFF;
        let truncated = portable_bitmap((0..100).map(|id| id * 7));
        for malformed in [
            Bytes::from_static(b"corrupt"),
            Bytes::from(bad_cookie),
            truncated.slice(..truncated.len() - 1),
            Bytes::new(),
        ] {
            assert!(operator
                .merge_batch_with_base(
                    &key,
                    Some(malformed.clone()),
                    &[merge_operands::encode_bitmap_add(1)]
                )
                .is_err());
            assert!(operator
                .merge(
                    &key,
                    Some(malformed.clone()),
                    merge_operands::encode_bitmap_add(1)
                )
                .is_err());
            assert!(operator
                .validate_merge_with_base(
                    &key,
                    Some(malformed),
                    &[merge_operands::encode_bitmap_add(1)]
                )
                .is_err());
        }
        for operand in [
            suffix(&portable_bitmap([2])),
            suffix(&operand_delta.encode()),
        ] {
            assert!(operator
                .merge_batch_with_base(
                    &key,
                    Some(portable_bitmap([1])),
                    std::slice::from_ref(&operand),
                )
                .is_err());
            assert!(operator
                .merge(&key, Some(portable_bitmap([1])), operand.clone())
                .is_err());
            assert!(operator
                .validate_merge_with_base(&key, None, &[operand])
                .is_err());
        }
    }

    /// Adjacency rows already decode as their readers do: a plain row ignores
    /// trailing bytes and a delta frame is strict.
    #[test]
    fn adjacency_rows_ignore_trailing_bytes_only_on_plain_stored_rows() {
        let key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::Adjacency(AdjacencyKey::new(1)),
        }
        .to_bytes();
        let operator = HelixMergeOperator::new();
        let mut stored = edges::Edges::new();
        stored.add_out(1);
        stored.add_in(2);
        let plain = edges::encode_edges(&stored);
        let mut delta = edges::AdjacencyMembershipDelta::default();
        delta.add_out(3);
        let suffix = |row: &Bytes| Bytes::from([&row[..], b"deployed trailing bytes"].concat());
        let expected = operator
            .merge_batch_with_base(&key, Some(plain.clone()), &[delta.encode()])
            .unwrap();
        assert_eq!(
            operator
                .merge_batch_with_base(&key, Some(suffix(&plain)), &[delta.encode()])
                .unwrap(),
            expected
        );
        assert_eq!(
            operator
                .merge(&key, Some(suffix(&plain)), delta.encode())
                .unwrap(),
            operator.merge(&key, Some(plain), delta.encode()).unwrap()
        );
        assert!(operator
            .merge_batch_with_base(&key, Some(suffix(&delta.encode())), &[delta.encode()])
            .is_err());
        assert!(operator
            .validate_merge_with_base(&key, None, &[suffix(&delta.encode())])
            .is_err());
    }

    #[test]
    fn adjacency_delta_preserves_directional_removals_and_tombstones() {
        let key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::Adjacency(AdjacencyKey::new(1)),
        }
        .to_bytes();
        let operator = HelixMergeOperator::new();
        let mut base = edges::Edges::new();
        base.add_out(1);
        base.add_out(2);
        base.add_in(3);
        let mut older = edges::AdjacencyMembershipDelta::default();
        older.remove_out(1);
        older.add_in(4);
        let mut newer = edges::AdjacencyMembershipDelta::default();
        newer.remove_in(3);
        newer.add_out(5);
        let intermediate = operator
            .merge_batch(&key, None, &[older.encode(), newer.encode()])
            .expect("intermediate adjacency delta merges");
        assert!(
            edges::AdjacencyMembershipDelta::decode_if_delta(&intermediate)
                .unwrap()
                .is_some()
        );

        let resolved = operator
            .merge_batch_with_base(&key, Some(edges::encode_edges(&base)), &[intermediate])
            .expect("intermediate adjacency delta resolves against its base");
        let MergeResult::Value(resolved) = resolved else {
            panic!("non-empty adjacency resolves to a value")
        };
        let resolved = edges::decode_edges(&resolved).unwrap();
        assert_eq!(resolved.iter_out().collect::<Vec<_>>(), vec![2, 5]);
        assert_eq!(resolved.iter_in().collect::<Vec<_>>(), vec![4]);

        let mut remove_last = edges::AdjacencyMembershipDelta::default();
        remove_last.remove_out(7);
        let mut last = edges::Edges::new();
        last.add_out(7);
        assert_eq!(
            operator
                .merge_batch_with_base(
                    &key,
                    Some(edges::encode_edges(&last)),
                    &[remove_last.encode()],
                )
                .unwrap(),
            MergeResult::Tombstone
        );
    }

    #[test]
    fn v4_bitmap_merge_covers_absent_existing_single_multiple_and_ordering() {
        let key = v4_bitmap_key(DataScope::LegacyUnscoped);
        let operator = HelixMergeOperator::new();

        let absent = operator
            .merge(&key, None, merge_operands::encode_bitmap_add(8))
            .expect("absent-base bitmap merge succeeds");
        assert_eq!(decode_bitmap(absent), vec![8]);

        let existing = operator
            .merge(
                &key,
                Some(portable_bitmap([1, 8])),
                merge_operands::encode_bitmap_add(13),
            )
            .expect("existing-base bitmap merge succeeds");
        assert_eq!(decode_bitmap(existing), vec![1, 8, 13]);

        let operands = [
            merge_operands::encode_bitmap_add(21),
            portable_bitmap([3, 5]),
            merge_operands::encode_bitmap_add(3),
            merge_operands::encode_bitmap_add(21),
        ];
        let forward = operator
            .merge_batch(&key, Some(portable_bitmap([1, 3])), &operands)
            .expect("multi-operand bitmap merge succeeds");
        let mut reversed = operands;
        reversed.reverse();
        let reverse = operator
            .merge_batch(&key, Some(portable_bitmap([1, 3])), &reversed)
            .expect("reordered bitmap merge succeeds");
        assert_eq!(decode_bitmap(forward), vec![1, 3, 5, 21]);
        assert_eq!(decode_bitmap(reverse), vec![1, 3, 5, 21]);
    }

    #[test]
    fn v4_bitmap_merge_rejects_malformed_bases_and_operands() {
        let key = v4_bitmap_key(DataScope::LegacyUnscoped);
        let operator = HelixMergeOperator::new();
        assert!(operator
            .merge(
                &key,
                Some(Bytes::from_static(b"not-roaring")),
                merge_operands::encode_bitmap_add(1)
            )
            .is_err());
        assert!(operator
            .merge(&key, Some(portable_bitmap([1])), Bytes::from_static(b"bad"))
            .is_err());
        let mut malformed_delta = merge_operands::encode_bitmap_add(1).to_vec();
        malformed_delta[b"HLXRBM1\0".len()] = 0xFF;
        assert!(operator
            .merge_batch(
                &key,
                Some(portable_bitmap([1])),
                &[Bytes::from(malformed_delta)],
            )
            .is_err());

        let mut trailing_base = portable_bitmap([1]).to_vec();
        trailing_base.push(0xFF);
        assert!(operator
            .merge(
                &key,
                Some(Bytes::from(trailing_base.clone())),
                merge_operands::encode_bitmap_add(2),
            )
            .is_err());
        assert!(operator
            .merge_batch(
                &key,
                Some(Bytes::from(trailing_base)),
                &[merge_operands::encode_bitmap_add(2)],
            )
            .is_err());

        let mut trailing_operand = portable_bitmap([2]).to_vec();
        trailing_operand.push(0xFF);
        assert!(operator
            .merge(
                &key,
                Some(portable_bitmap([1])),
                Bytes::from(trailing_operand.clone()),
            )
            .is_err());
        assert!(operator
            .merge_batch(
                &key,
                Some(portable_bitmap([1])),
                &[Bytes::from(trailing_operand)],
            )
            .is_err());
    }

    #[test]
    fn v4_secondary_equality_bitmap_uses_typed_bitmap_merge_for_each_scope() {
        let EqualityValueProjection::Indexed(value) = project_equality_value(
            &crate::encoding::property::property_value::PropertyValue::String("shared".to_string()),
        ) else {
            panic!("string equality value is indexable");
        };
        let kind = V2ScopedKey::SecondaryEqualityBitmap(
            SecondaryEqualityBitmapKey::try_new(
                IndexId::new(7).unwrap(),
                IndexGenerationId::new(9).unwrap(),
                IndexElementKind::Node,
                value,
            )
            .unwrap(),
        );
        for scope in [
            DataScope::LegacyUnscoped,
            DataScope::Tenant(TenantId::from_u128(
                0x0600_0000_0000_0000_0000_0000_0000_0000,
            )),
            DataScope::Tenant(TenantId::from_u128(
                0x0601_0000_0000_0000_0000_0000_0000_0000,
            )),
            DataScope::Tenant(TenantId::from_u128(
                0xFD00_0000_0000_0000_0000_0000_0000_0000,
            )),
        ] {
            let key = V2Key::Data {
                scope,
                kind: kind.clone(),
            }
            .to_bytes();
            if matches!(scope, DataScope::Tenant(_)) {
                assert_eq!(key.first().copied(), Some(0xFD));
            }
            let merged = HelixMergeOperator::new()
                .merge_batch(
                    &key,
                    None,
                    &[
                        merge_operands::encode_bitmap_add(5),
                        merge_operands::encode_bitmap_add(8),
                    ],
                )
                .unwrap();
            assert_eq!(decode_bitmap(merged), vec![5, 8]);
        }
    }

    #[test]
    fn only_typed_v4_equality_bitmap_keys_use_the_new_bitmap_dispatch() {
        let index_id = IndexId::new(7).unwrap();
        let generation = IndexGenerationId::new(9).unwrap();
        let v3_equality = SecondaryEntryKey::try_new(
            index_id,
            generation,
            SecondaryEntryLane::NodeEquality,
            CanonicalSecondaryValue::equality_string("shared"),
            Some(IndexEntityId::new(11)),
        )
        .unwrap();
        let v3_range = SecondaryEntryKey::try_new(
            index_id,
            generation,
            SecondaryEntryLane::NodeRangeAscending,
            CanonicalSecondaryValue::range_string(RangeIndexDirection::Asc, "shared"),
            Some(IndexEntityId::new(11)),
        )
        .unwrap();
        let negative_keys = [
            V2Key::Data {
                scope: DataScope::LegacyUnscoped,
                kind: V2ScopedKey::SecondaryEntry(v3_equality),
            }
            .to_bytes(),
            V2Key::Data {
                scope: DataScope::LegacyUnscoped,
                kind: V2ScopedKey::SecondaryEntry(v3_range),
            }
            .to_bytes(),
            V2Key::Data {
                scope: DataScope::LegacyUnscoped,
                kind: V2ScopedKey::TextManifestRoot(TextManifestRootKey {
                    index_id,
                    generation,
                    partition: PartitionFingerprint::new([0x22; 32]),
                }),
            }
            .to_bytes(),
            V2Key::Data {
                scope: DataScope::LegacyUnscoped,
                kind: V2ScopedKey::VectorPartitionMapping(VectorPartitionMappingKey {
                    index_id,
                    generation,
                    partition: PartitionFingerprint::new([0x33; 32]),
                }),
            }
            .to_bytes(),
            DataKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: DataKeyKind::NodeProperty(NodePropertyKey::new(11)),
            }
            .to_bytes(),
        ];
        for key in negative_keys {
            assert!(!matches!(
                HelixMergeOperator::key_type(&key),
                MergeKeyType::Bitmap(_)
            ));
        }

        let valid = v4_bitmap_key(DataScope::LegacyUnscoped);
        assert_eq!(
            HelixMergeOperator::key_type(&valid),
            MergeKeyType::Bitmap(BitmapBase::Strict)
        );
        for truncated_len in 0..valid.len() {
            assert!(!matches!(
                HelixMergeOperator::key_type(&valid[0..truncated_len]),
                MergeKeyType::Bitmap(_)
            ));
        }
    }

    #[tokio::test]
    async fn concurrent_v4_additions_survive_cold_reopen() {
        let store = Arc::new(InMemory::new());
        let path = "merge-operator-concurrent-v4-additions";
        let db = Arc::new(
            slatedb::Db::builder(path, store.clone())
                .with_merge_operator(Arc::new(HelixMergeOperator::new()))
                .build()
                .await
                .expect("concurrent bitmap database opens"),
        );
        let key = v4_bitmap_key(DataScope::Tenant(TenantId::from_u128(
            0xFD00_0000_0000_0000_0000_0000_0000_0042,
        )));
        let mut tasks = tokio::task::JoinSet::new();
        for id in 0..128 {
            let db = Arc::clone(&db);
            let key = key.clone();
            tasks.spawn(async move { db.merge(&key, merge_operands::encode_bitmap_add(id)).await });
        }
        while let Some(result) = tasks.join_next().await {
            result
                .expect("concurrent bitmap task joins")
                .expect("concurrent bitmap merge succeeds");
        }
        let expected = (0..128).collect::<Vec<_>>();
        assert_eq!(
            decode_bitmap(
                db.get(&key)
                    .await
                    .expect("concurrent bitmap reads")
                    .expect("concurrent bitmap exists")
            ),
            expected
        );
        db.close().await.expect("concurrent bitmap database closes");
        drop(db);

        let reopened = slatedb::Db::builder(path, store)
            .with_merge_operator(Arc::new(HelixMergeOperator::new()))
            .build()
            .await
            .expect("concurrent bitmap database reopens");
        assert_eq!(
            decode_bitmap(
                reopened
                    .get(&key)
                    .await
                    .expect("reopened bitmap reads")
                    .expect("reopened bitmap exists")
            ),
            expected
        );
        reopened
            .close()
            .await
            .expect("reopened bitmap database closes");
    }

    #[tokio::test]
    async fn batched_bitmap_removals_survive_cold_reopen_without_empty_rows() {
        const MEMBERS: u64 = 250;

        let store = Arc::new(InMemory::new());
        let path = "merge-operator-batched-removals";
        let db = slatedb::Db::builder(path, store.clone())
            .with_merge_operator(Arc::new(HelixMergeOperator::new()))
            .build()
            .await
            .expect("batched removal database opens");
        let key = v4_bitmap_key(DataScope::LegacyUnscoped);
        db.put(&key, portable_bitmap(0..MEMBERS))
            .await
            .expect("bitmap base persists");

        let transaction = db
            .begin(slatedb::IsolationLevel::SerializableSnapshot)
            .expect("batched removal transaction begins");
        for id in 0..MEMBERS {
            let mut delta = BitmapMembershipDelta::default();
            delta.remove(id);
            transaction
                .merge_disjoint(&key, [id.to_be_bytes()], delta.encode())
                .expect("batched removal stages");
        }
        transaction
            .commit()
            .await
            .expect("batched removal transaction commits");
        assert_eq!(db.get(&key).await.expect("removed bitmap reads"), None);

        db.close().await.expect("batched removal database closes");
        let reopened = slatedb::Db::builder(path, store)
            .with_merge_operator(Arc::new(HelixMergeOperator::new()))
            .build()
            .await
            .expect("batched removal database reopens");
        assert_eq!(
            reopened
                .get(&key)
                .await
                .expect("reopened removed bitmap reads"),
            None
        );
        reopened
            .close()
            .await
            .expect("reopened removal database closes");
    }

    #[test]
    fn bitmap_add_operands_commute_for_every_existing_bitmap() {
        let key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(1, 3)),
        }
        .to_bytes();
        let mut existing = RoaringTreemap::new();
        existing.insert(41);
        let existing = BitmapMergeOperator::encode(&existing).expect("existing bitmap encodes");
        let operator = HelixMergeOperator::new();

        let left_then_right = operator
            .merge(
                &key,
                Some(existing.clone()),
                merge_operands::encode_bitmap_add(42),
            )
            .and_then(|value| {
                operator.merge(&key, Some(value), merge_operands::encode_bitmap_add(43))
            })
            .expect("left-then-right bitmap operands merge");
        let right_then_left = operator
            .merge(&key, Some(existing), merge_operands::encode_bitmap_add(43))
            .and_then(|value| {
                operator.merge(&key, Some(value), merge_operands::encode_bitmap_add(42))
            })
            .expect("right-then-left bitmap operands merge");

        let left_then_right = RoaringTreemap::deserialize_from(Cursor::new(left_then_right))
            .expect("left-then-right bitmap decodes");
        let right_then_left = RoaringTreemap::deserialize_from(Cursor::new(right_then_left))
            .expect("right-then-left bitmap decodes");
        assert_eq!(left_then_right, right_then_left);
        assert_eq!(left_then_right.iter().collect::<Vec<_>>(), vec![41, 42, 43],);
    }

    #[test]
    fn layer0_merge_preserves_simhash_across_neighbor_delta() {
        let mut key = vec![VECTOR_HOT_KEYSPACE_PREFIX];
        key.extend_from_slice(&9_u64.to_be_bytes());
        key.push(KEY_KIND_LAYER0_VEC_KS);
        key.extend_from_slice(&3_u64.to_be_bytes());
        let operator = HelixMergeOperator::new();
        let mut simhash = vec![merge_operands::LAYER0_SIMHASH_SET];
        simhash.extend_from_slice(&0x0102_0304_0506_0708_u64.to_le_bytes());
        let merged = operator
            .merge_batch(
                &Bytes::from(key),
                None,
                &[
                    merge_operands::EdgeDelta::AddOut(7).encode(),
                    Bytes::from(simhash),
                ],
            )
            .expect("merge succeeds");
        assert_eq!(
            vectors::decode_layer0_neighbors_and_simhash(&merged).expect("layer0 decodes"),
            (vec![7], Some(0x0102_0304_0506_0708))
        );
    }

    #[test]
    fn edge_operands_cover_every_closed_operation() {
        assert!(EdgeMergeOperator::decode_operand(&[0x00]).is_err());

        let mut state = edges::Edges::new();
        let apply = |state: &mut edges::Edges, delta: merge_operands::EdgeDelta| {
            EdgeMergeOperator::decode_operand(&delta.encode())
                .expect("a single-membership operand decodes")
                .apply_to(state);
        };
        apply(&mut state, merge_operands::EdgeDelta::AddOut(11));
        apply(&mut state, merge_operands::EdgeDelta::AddIn(12));
        assert!(state.contains_out(11));
        assert!(state.contains_in(12));
        apply(&mut state, merge_operands::EdgeDelta::RemoveOut(11));
        apply(&mut state, merge_operands::EdgeDelta::RemoveIn(12));
        assert_eq!(state.num_edges_out(), 0);
        assert_eq!(state.num_edges_in(), 0);

        state.add_out(13);
        state.add_in(14);
        apply(&mut state, merge_operands::EdgeDelta::ResetOut);
        assert_eq!(state.num_edges_out(), 0);
        assert!(state.contains_in(14));
        state.remove_in(14);

        let mut encoded = edges::Edges::new();
        encoded.add_out(17);
        encoded.add_in(19);
        EdgeMergeOperator::decode_operand(&edges::encode_edges(&encoded))
            .unwrap()
            .apply_to(&mut state);
        assert!(EdgeMergeOperator::decode_operand(b"not-an-edge-value").is_err());
        assert!(state.contains_out(17));
        assert!(state.contains_in(19));
    }

    #[test]
    fn edge_merge_covers_existing_delta_value_and_decode_failure_contracts() {
        let key = Bytes::from_static(b"edge");
        let operator = EdgeMergeOperator;

        let merged = operator
            .merge(
                &key,
                Some(merge_operands::EdgeDelta::AddOut(5).encode()),
                merge_operands::EdgeDelta::AddIn(7).encode(),
            )
            .expect("delta-valued existing state is applied");
        let decoded = edges::decode_edges(&merged).expect("merged edges decode");
        assert!(decoded.contains_out(5));
        assert!(decoded.contains_in(7));

        let batch = operator
            .merge_batch(
                &key,
                Some(merge_operands::EdgeDelta::AddOut(3).encode()),
                &[
                    merge_operands::EdgeDelta::ResetOut.encode(),
                    merge_operands::EdgeDelta::AddOut(9).encode(),
                ],
            )
            .expect("batch deltas merge from oldest to newest");
        let decoded = edges::decode_edges(&batch).expect("batch edges decode");
        assert_eq!(decoded.iter_out().collect::<Vec<_>>(), vec![9]);

        assert!(operator
            .merge(
                &key,
                Some(Bytes::from_static(b"malformed-base")),
                merge_operands::EdgeDelta::AddOut(1).encode(),
            )
            .is_err());
        assert!(operator
            .merge_batch(
                &key,
                Some(Bytes::from_static(b"malformed-base")),
                &[merge_operands::EdgeDelta::AddOut(1).encode()],
            )
            .is_err());
    }

    #[test]
    fn layer_zero_operand_contract_covers_clear_reset_deduplication_and_failures() {
        let bits = 0xABCD_EF01_2345_6789_u64;
        let mut set = vec![merge_operands::LAYER0_SIMHASH_SET];
        set.extend_from_slice(&bits.to_le_bytes());
        assert_eq!(
            merge_operands::decode_layer0_simhash_operand(&set),
            Some(Some(bits))
        );
        assert_eq!(
            merge_operands::decode_layer0_simhash_operand(&[merge_operands::LAYER0_SIMHASH_CLEAR]),
            Some(None)
        );
        assert_eq!(
            merge_operands::decode_layer0_simhash_operand(&[merge_operands::LAYER0_SIMHASH_SET]),
            None
        );
        assert_eq!(
            merge_operands::decode_layer0_simhash_operand(&[
                merge_operands::LAYER0_SIMHASH_CLEAR,
                0
            ]),
            None
        );

        let mut state = Layer0State::default();
        Layer0NeighborMergeOperator::apply_delta(&mut state, merge_operands::EdgeDelta::AddOut(9));
        Layer0NeighborMergeOperator::apply_delta(&mut state, merge_operands::EdgeDelta::AddOut(9));
        Layer0NeighborMergeOperator::apply_delta(&mut state, merge_operands::EdgeDelta::AddOut(3));
        assert_eq!(state.neighbors, vec![3, 9]);
        Layer0NeighborMergeOperator::apply_delta(
            &mut state,
            merge_operands::EdgeDelta::RemoveOut(7),
        );
        Layer0NeighborMergeOperator::apply_delta(
            &mut state,
            merge_operands::EdgeDelta::RemoveOut(3),
        );
        Layer0NeighborMergeOperator::apply_delta(&mut state, merge_operands::EdgeDelta::AddIn(1));
        Layer0NeighborMergeOperator::apply_delta(
            &mut state,
            merge_operands::EdgeDelta::RemoveIn(1),
        );
        assert_eq!(state.neighbors, vec![9]);

        Layer0NeighborMergeOperator::apply_operand(&mut state, &set)
            .expect("SimHash set operand is valid");
        assert_eq!(state.simhash_bits, Some(bits));
        Layer0NeighborMergeOperator::apply_operand(
            &mut state,
            &[merge_operands::LAYER0_SIMHASH_CLEAR],
        )
        .expect("SimHash clear operand is valid");
        assert_eq!(state.simhash_bits, None);

        Layer0NeighborMergeOperator::apply_operand(
            &mut state,
            &vectors::encode_layer0_neighbors(&[4, 2]),
        )
        .expect("legacy neighbor value is valid");
        assert_eq!(state.neighbors, vec![2, 4]);
        assert_eq!(state.simhash_bits, None);
        Layer0NeighborMergeOperator::apply_operand(
            &mut state,
            &vectors::encode_layer0_record(&[8], Some(bits)),
        )
        .expect("current layer-zero value is valid");
        assert_eq!(state.neighbors, vec![8]);
        assert_eq!(state.simhash_bits, Some(bits));

        Layer0NeighborMergeOperator::apply_delta(&mut state, merge_operands::EdgeDelta::ResetOut);
        assert!(state.neighbors.is_empty());
        assert!(
            Layer0NeighborMergeOperator::apply_operand(&mut state, b"malformed-layer-zero")
                .is_err()
        );
    }

    #[test]
    fn counter_other_and_dispatch_contracts_cover_every_merge_shape() {
        let counter = CounterMergeOperator;
        let key = Bytes::from_static(b"counter");
        assert_eq!(merge_operands::decode_counter(b"short"), 0);
        assert_eq!(merge_operands::decode_counter(&7_i64.to_be_bytes()), 7);
        assert_eq!(
            merge_operands::decode_counter(
                &counter
                    .merge(
                        &key,
                        Some(merge_operands::encode_counter(2)),
                        merge_operands::encode_counter(-7)
                    )
                    .expect("counter merge succeeds")
            ),
            -5
        );
        assert_eq!(
            merge_operands::decode_counter(
                &counter
                    .merge_batch(
                        &key,
                        None,
                        &[
                            merge_operands::encode_counter(3),
                            merge_operands::encode_counter(4)
                        ]
                    )
                    .expect("counter batch succeeds")
            ),
            7
        );
        assert_eq!(
            merge_operands::decode_counter(
                &counter
                    .merge_batch(
                        &key,
                        None,
                        &[
                            merge_operands::encode_counter(i64::MAX),
                            merge_operands::encode_counter(1)
                        ]
                    )
                    .expect("counter batch saturates")
            ),
            i64::MAX
        );
        assert_eq!(
            merge_operands::decode_counter(
                &counter
                    .merge(
                        &key,
                        Some(merge_operands::encode_counter(i64::MIN)),
                        merge_operands::encode_counter(-1)
                    )
                    .expect("counter merge saturates")
            ),
            i64::MIN
        );

        // However SlateDB splits a run of operands into base-less folds, the
        // count resolved against the base is the floored sum of them all.
        let resolve = |base: i64, folds: &[&[i64]]| {
            let folded = folds
                .iter()
                .map(|fold| {
                    let operands = fold
                        .iter()
                        .copied()
                        .map(merge_operands::encode_counter)
                        .collect::<Vec<_>>();
                    counter
                        .merge_batch(&key, None, &operands)
                        .expect("counter fold succeeds")
                })
                .collect::<Vec<_>>();
            let MergeResult::Value(resolved) = counter
                .merge_batch_with_base(&key, Some(merge_operands::encode_counter(base)), &folded)
                .expect("counter resolution succeeds")
            else {
                panic!("a counter never resolves to a tombstone");
            };
            merge_operands::decode_counter(&resolved)
        };
        assert_eq!(resolve(2, &[&[-5, 3]]), 0);
        assert_eq!(resolve(2, &[&[-5], &[3]]), 0);
        assert_eq!(resolve(10, &[&[-5]]), 5);
        assert_eq!(resolve(10, &[&[-5], &[-2, 1]]), 4);
        assert_eq!(resolve(2, &[&[-7]]), 0);
        let pairwise = [-5, 3].into_iter().fold(None, |folded, operand| {
            Some(
                counter
                    .merge(&key, folded, merge_operands::encode_counter(operand))
                    .expect("counter merge succeeds"),
            )
        });
        assert_eq!(
            pairwise.as_deref().map(merge_operands::decode_counter),
            Some(-2)
        );

        let operator = HelixMergeOperator::new();
        let other = Bytes::from_static(b"unowned-key");
        assert_eq!(
            operator
                .merge(
                    &other,
                    Some(Bytes::from_static(b"old")),
                    Bytes::from_static(b"new")
                )
                .expect("other merge returns the operand"),
            Bytes::from_static(b"new")
        );
        assert_eq!(
            operator
                .merge_batch(
                    &other,
                    Some(Bytes::from_static(b"old")),
                    &[Bytes::from_static(b"first"), Bytes::from_static(b"second")],
                )
                .expect("other batch returns its first operand"),
            Bytes::from_static(b"first")
        );
        assert_eq!(
            operator
                .merge_batch(&other, Some(Bytes::from_static(b"old")), &[])
                .expect("other empty batch preserves existing state"),
            Bytes::from_static(b"old")
        );
        assert!(operator.merge_batch(&other, None, &[]).is_err());

        assert_eq!(
            HelixMergeOperator::key_type(&[METADATA_PREFIX]),
            MergeKeyType::Counter
        );
        assert_eq!(HelixMergeOperator::key_type(&other), MergeKeyType::Other);
        let metadata_key = Bytes::from_static(&[METADATA_PREFIX, b'c']);
        let folded = operator
            .merge_batch(&metadata_key, None, &[merge_operands::encode_counter(-5)])
            .expect("a metadata key folds as a counter");
        assert_eq!(merge_operands::decode_counter(&folded), -5);
        assert!(matches!(
            operator.merge_batch_with_base(
                &metadata_key,
                Some(merge_operands::encode_counter(2)),
                &[folded],
            ),
            Ok(MergeResult::Value(resolved)) if merge_operands::decode_counter(&resolved) == 0
        ));
    }
}
