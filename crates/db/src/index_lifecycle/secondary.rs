//! Generation-qualified secondary-index build, serving, mutation, and cleanup.
//!
//! [`SecondaryIndexDriver`] advances one bounded outbox checkpoint at a time.
//! Source scans read authoritative graph property rows; concurrent mutations
//! either maintain an `Active` generation or coalesce one entity delta for a
//! hidden `Building` generation in the same graph transaction. Catch-up always
//! re-reads authoritative state, so a delta is a reconciliation marker rather
//! than an optional copy of a property value.
//!
//! Serving reads only canonical generation-qualified rows selected by an exact
//! Active handle. The interpreter owns the surrounding request lease and
//! admits each call as one bounded physical batch before these functions touch
//! storage.

use std::collections::{BTreeMap, BTreeSet, HashMap};
#[cfg(test)]
use std::num::NonZeroU64;
use std::ops::Bound;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use slatedb::{DbReadOps, DbTransaction};

use crate::config::{IndexLifecycleScanTuning, RangeIndexDirection, SearchIndexBatchLimits};
use crate::encoding::indexes::range::RangeIndexDirection as StorageRangeIndexDirection;
use crate::encoding::property::property_value::PropertyValue;
use crate::encoding::property::Property;
#[cfg(test)]
use crate::encoding::v2::keys::metadata::MetadataKey;
use crate::encoding::v2::keys::scope::DataScope;
#[cfg(test)]
use crate::encoding::v2::keys::GlobalKeyKind;
use crate::encoding::v2::keys::ManagedIndexKey as IndexKey;
use crate::encoding::v2::keys::{
    CanonicalSecondaryValue, IndexEntity, IndexEntityStateKey, RecordKind, ScopedKey,
    SecondaryEntryKey, SecondaryEntryLane, SecondaryEqualityBitmapKey, STORAGE_KEY_MAX_LEN,
};
use crate::encoding::v2::keys::{
    DataKey, DataKeyKind, EdgePropertyByIdKey, KeyPrefix, NodePropertyKey,
};
#[cfg(test)]
use crate::encoding::v2::values::id_allocation::IdAllocationWatermarkValue;
use crate::encoding::v2::values::property::equality_index_value::{
    prepare_equality_value, project_equality_value, EqualityValueProjection,
};
use crate::encoding::v2::values::property::range_index_value::{
    project_range_value, CanonicalRangeValue, RangeValueProjection,
};
use crate::encoding::v2::values::property::view;
use crate::encoding::v2::values::{
    decode_applied_state, decode_build_delta, decode_index_record, decode_secondary_entry,
    encode_applied_state, encode_build_delta, encode_secondary_entry, BitmapMembershipDelta,
    SecondaryEqualityBitmapValue,
};
use crate::error::{HelixDbError, Result, SecondaryIndexValueError};
use crate::index_lifecycle::outbox::{
    CleanupEnd, CommittedOperationStep, CommittedStepState, DriverPreparation,
    IndexOperationDriver, IndexOperationStepExecution, IndexOperationStepPermit,
    IndexOperationStepResult, PreparedIndexOperationStep,
};
use crate::index_lifecycle::repository::ReaderStorageCompatibility;
use crate::index_lifecycle::work::{
    AppliedEntityStateValue, AppliedFamilyState, CoalescedBuildDeltaState,
    CoalescedBuildDeltaValue, SecondaryEntryValue,
};
#[cfg(any(test, feature = "index-lifecycle-testing"))]
use crate::index_lifecycle::IndexStateV2;
use crate::index_lifecycle::{
    dropped, ActiveIndexHandle, BuildOperationOutcome, DroppedGenerationRows, IndexCursor,
    IndexElementKind, IndexEntityId, IndexGenerationId, IndexId, IndexOperationBlocker,
    IndexOperationFamily, IndexOperationId, IndexOperationOutcome, IndexOperationProgress,
    IndexOperationRecord, IndexRecordV2, NoCursorProgress, OperationCounters, PrefixScanProgress,
    SecondaryBuildProgress, SecondaryBuildStage, SecondaryCleanupProgress, SourceScanProgress,
    ValidatedDynamicIndexDefinition, ValidatedSecondaryIndexDefinition,
};

use super::{IndexScopeGates, StepGate};

pub(crate) mod delta_ledger;
mod exact;
pub(crate) use exact::lookup_active_unique_equality_batch_admitted;
#[cfg(any(test, feature = "index-lifecycle-testing"))]
pub(crate) use exact::scan_active_range_generation_with_membership;
pub(crate) use exact::{
    count_active_range_generation_with_membership, lookup_active_equality_batch_admitted,
    lookup_active_equality_generations_admitted, lookup_active_equality_point_admitted,
    record_equality_graph_read, scan_active_range_generation_ordered, EqualityLane,
    ExactRangeScanProgress, OrderedRangeCursor,
};
#[cfg(test)]
pub(crate) use exact::{
    lookup_active_equality_literal_batch, lookup_active_equality_point_literal,
};

#[cfg(any(test, feature = "bench-internals"))]
pub(crate) mod hot_path_benchmark;
#[cfg(any(test, feature = "bench-internals"))]
mod metrics;
#[cfg(test)]
pub(crate) use metrics::SecondaryEqualityReadMetrics;
#[cfg(any(test, feature = "bench-internals"))]
pub(crate) use metrics::{
    equality_read_metrics, reset_equality_read_metrics, EqualityReadObserver,
};
#[cfg(any(test, feature = "bench-internals"))]
use metrics::{record, ReadKind};

/// Records one logical point read issued by the complete equality-serving path.
#[inline]
pub(crate) fn record_equality_point_read() {
    #[cfg(any(test, feature = "bench-internals"))]
    record(ReadKind::Point);
}

/// Family driver sharing the lifecycle scope gate.
pub(crate) struct SecondaryIndexDriver {
    scope_gates: Arc<IndexScopeGates>,
    scan_tuning: IndexLifecycleScanTuning,
    /// Consecutive preparations of each operation that found its build where
    /// the previous one left it, with that point.
    stalled_preparations: parking_lot::Mutex<HashMap<IndexOperationId, (StallPoint, u32)>>,
    /// Each activating operation's exact drains so far: the backlog the last
    /// one observed and how many ran.
    activation_drains: parking_lot::Mutex<HashMap<IndexOperationId, (usize, u32)>>,
}

/// Where a preparation found its build, for counting preparations that made
/// no progress: the stage, with its cursor where it has one. A preparation in
/// another stage starts a new count even when both cursors are empty.
#[derive(Debug, Clone, PartialEq, Eq)]
enum StallPoint {
    Scan(Option<IndexCursor>),
    Validate(Option<IndexCursor>),
}

/// Unfenced preparations without progress before a scan or validation step
/// fences writers, and the most exact drains activation runs before it takes
/// its permit.
///
/// A unique scan conflicts with every claiming write to an entity of its
/// batch (see [`release_while_building`]), and a validation batch with every
/// write to an entity it releases, so writes that keep hitting one batch,
/// such as a hot row, could otherwise stop either forever. Validation also
/// makes no progress while writes keep the backlog beyond
/// [`GATED_BACKLOG_BATCHES`] faster than exact drains reduce it. The fenced
/// preparation handles one batch with writers excluded (validation first
/// drains the whole backlog), so the build always advances, and its stall is
/// bounded by one batch plus what this many preparations let accumulate.
const PREPARATIONS_BEFORE_FENCE: u32 = 8;

impl core::fmt::Debug for SecondaryIndexDriver {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter
            .debug_struct("SecondaryIndexDriver")
            .finish_non_exhaustive()
    }
}

impl SecondaryIndexDriver {
    /// Installs secondary lifecycle work against the mutation authority.
    pub(crate) fn new(scope_gates: Arc<IndexScopeGates>) -> Self {
        Self {
            scope_gates,
            scan_tuning: IndexLifecycleScanTuning::default(),
            stalled_preparations: parking_lot::Mutex::new(HashMap::new()),
            activation_drains: parking_lot::Mutex::new(HashMap::new()),
        }
    }

    /// Records one preparation at `point` and returns whether more than
    /// [`PREPARATIONS_BEFORE_FENCE`] consecutive preparations found the build
    /// there, so this one must fence writers.
    fn preparation_stalled(&self, operation: &IndexOperationRecord, point: StallPoint) -> bool {
        let mut stalled = self.stalled_preparations.lock();
        let entry = stalled
            .entry(operation.operation_id())
            .or_insert_with(|| (point.clone(), 0));
        if entry.0 != point {
            *entry = (point, 0);
        }
        entry.1 = entry.1.saturating_add(1);
        entry.1 > PREPARATIONS_BEFORE_FENCE
    }

    /// Forgets an operation's stall count once it leaves the stages that keep
    /// one.
    fn reset_stalled_preparations(&self, operation: &IndexOperationRecord) {
        self.stalled_preparations
            .lock()
            .remove(&operation.operation_id());
        self.activation_drains
            .lock()
            .remove(&operation.operation_id());
    }

    /// Records an activation preparation that observed `backlog` entities,
    /// `None` past the reach it counts to, and returns whether it should drain
    /// by exact keys again: only while the backlog keeps shrinking, for at
    /// most [`PREPARATIONS_BEFORE_FENCE`] drains. A backlog that writes regrow
    /// as fast as exact drains remove it would otherwise leave the permit more
    /// than it would have drained up front. An uncounted backlog shows no
    /// trend, so only the bound stops it.
    fn activation_drains_again(
        &self,
        operation: &IndexOperationRecord,
        backlog: Option<usize>,
    ) -> bool {
        let mut drains = self.activation_drains.lock();
        let entry = drains
            .entry(operation.operation_id())
            .or_insert((usize::MAX, 0));
        if entry.1 >= PREPARATIONS_BEFORE_FENCE || backlog.is_some_and(|backlog| backlog >= entry.0)
        {
            return false;
        }
        *entry = (backlog.unwrap_or(usize::MAX), entry.1 + 1);
        true
    }

    /// Applies runtime source-scan prefetching without admitting blocks to cache.
    pub(crate) const fn with_scan_tuning(mut self, scan_tuning: IndexLifecycleScanTuning) -> Self {
        self.scan_tuning = scan_tuning;
        self
    }
}

/// Work prepared before one secondary step's repository transaction opens.
pub(crate) struct PreparedSecondaryOperationStep {
    step: PreparedSecondaryStep,
}

enum PreparedSecondaryStep {
    /// A catch-up or validation backlog beyond [`GATED_BACKLOG_BATCHES`], or
    /// an activation backlog beyond [`ACTIVATION_BACKLOG_BATCHES`]: exact
    /// durable delta keys selected without adding an SSI range read,
    /// reconciled while writes continue.
    Exact { keys: Vec<IndexEntityStateKey> },
    /// One validation batch whose applied-state keys were observed before its
    /// transaction opened, with the counters it continues from. It fences
    /// writers only once validation stalls (see [`PREPARATIONS_BEFORE_FENCE`]).
    Validate {
        counters: OperationCounters,
        batch: ObservedValidationBatch,
    },
    /// A catch-up or activation step that fences the scope's writers:
    /// catch-up holds the write fence, activation the lifecycle permit.
    /// `deltas` are the keys the last observation under that permit read,
    /// about [`GATED_BACKLOG_BATCHES`] batches at most: every pending delta,
    /// unless a drain blocked on one of them. Bounded drains committed under it reconciled every delta through
    /// `drained_through`, so the step's own drain resumes after it and passes
    /// every key or blocks on the entity one of them blocked on; `counters`
    /// include their work.
    Gated {
        counters: OperationCounters,
        drained_through: Option<Bytes>,
        deltas: GatedDeltas,
    },
}

/// The delta keys a gated step drains after the bounded drains before it,
/// read by the last observation under its permit.
#[derive(Debug)]
enum GatedDeltas {
    /// Every pending delta: the observation was within its reach.
    Every(Vec<Bytes>),
    /// One reach of a larger backlog, on whose first delta after the
    /// drains' resume key a bounded drain blocked. The step blocks on the
    /// same entity: no writer runs under the permit.
    Blocked(Vec<Bytes>),
}

impl GatedDeltas {
    fn keys(&self) -> &[Bytes] {
        match self {
            Self::Every(keys) | Self::Blocked(keys) => keys,
        }
    }

    /// Passes the step's `result` on, unless it did not block on keys a
    /// bounded drain blocked on: they are not every pending delta, so
    /// nothing else may follow from them. The step then retries from a new
    /// observation.
    fn confirm(&self, result: IndexOperationStepResult) -> Result<IndexOperationStepResult> {
        match (self, result) {
            (Self::Blocked(_), result)
                if !matches!(result, IndexOperationStepResult::Blocked(_)) =>
            {
                Err(HelixDbError::TransactionConflict(
                    "a gated secondary step passed the delta its drain blocked on".to_string(),
                ))
            }
            (_, result) => Ok(result),
        }
    }
}

impl PreparedSecondaryOperationStep {
    /// Stages the prepared exact-key batch or gated step.
    pub(crate) async fn stage(
        &self,
        transaction: &impl crate::transaction::Mutation,
        scope: DataScope,
        operation: &IndexOperationRecord,
        limits: SearchIndexBatchLimits,
    ) -> Result<IndexOperationStepExecution> {
        let record = load_operation_index(transaction, scope, operation).await?;
        let ValidatedDynamicIndexDefinition::Secondary(definition) = record.definition() else {
            return Err(corruption(
                "prepared secondary operation loaded another family",
            ));
        };
        let IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(stage)) =
            operation.progress()
        else {
            return Err(corruption(
                "prepared secondary step received another operation stage",
            ));
        };
        let result = match (&self.step, stage) {
            (PreparedSecondaryStep::Exact { keys }, SecondaryBuildStage::CatchUp(progress)) => {
                catch_up_exact(
                    transaction,
                    scope,
                    operation,
                    definition,
                    progress.counters,
                    ExactDrain::CatchUp,
                    limits,
                    keys,
                )
                .await
            }
            (PreparedSecondaryStep::Exact { keys }, SecondaryBuildStage::Validate(progress)) => {
                catch_up_exact(
                    transaction,
                    scope,
                    operation,
                    definition,
                    progress.counters,
                    ExactDrain::Validation(progress.cursor.as_ref()),
                    limits,
                    keys,
                )
                .await
            }
            (
                PreparedSecondaryStep::Gated {
                    counters,
                    drained_through,
                    deltas,
                },
                SecondaryBuildStage::CatchUp(progress),
            ) => {
                let progress = PrefixScanProgress {
                    cursor: progress.cursor.clone(),
                    counters: *counters,
                };
                let result = catch_up(
                    transaction,
                    scope,
                    operation,
                    definition,
                    &progress,
                    deltas.keys(),
                    drained_through.clone(),
                    limits,
                )
                .await?;
                deltas.confirm(result)
            }
            (
                PreparedSecondaryStep::Validate { counters, batch },
                SecondaryBuildStage::Validate(progress),
            ) => {
                validate_observed_batch(
                    transaction,
                    scope,
                    operation,
                    definition,
                    progress.cursor.clone(),
                    *counters,
                    limits,
                    batch,
                )
                .await
            }
            (
                PreparedSecondaryStep::Gated {
                    counters,
                    drained_through,
                    deltas,
                },
                SecondaryBuildStage::Activate(_),
            ) => {
                let result = activate(
                    transaction,
                    scope,
                    operation,
                    definition,
                    *counters,
                    deltas.keys(),
                    drained_through.clone(),
                    limits,
                )
                .await?;
                deltas.confirm(result)
            }
            (PreparedSecondaryStep::Exact { keys }, SecondaryBuildStage::Activate(progress)) => {
                catch_up_exact(
                    transaction,
                    scope,
                    operation,
                    definition,
                    progress.counters,
                    ExactDrain::Activation,
                    limits,
                    keys,
                )
                .await
            }
            (PreparedSecondaryStep::Exact { .. }, SecondaryBuildStage::Scan(_))
            | (
                PreparedSecondaryStep::Gated { .. },
                SecondaryBuildStage::Scan(_) | SecondaryBuildStage::Validate(_),
            )
            | (
                PreparedSecondaryStep::Validate { .. },
                SecondaryBuildStage::Scan(_)
                | SecondaryBuildStage::CatchUp(_)
                | SecondaryBuildStage::Activate(_),
            ) => Err(corruption(
                "prepared secondary step received another build stage",
            )),
        }?;
        Ok(IndexOperationStepExecution::new(result))
    }
}

/// One generation and its only legal ordinary-mutation behavior.
#[derive(Debug, Clone)]
struct SecondaryMutationTarget {
    index_id: IndexId,
    generation: IndexGenerationId,
    definition: ValidatedSecondaryIndexDefinition,
    mode: SecondaryMutationMode,
}

/// Closed maintenance choice derived from canonical lifecycle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SecondaryMutationMode {
    MaintainActive,
    RecordBuildDelta,
}

/// Transaction-local secondary generations loaded from canonical records.
#[derive(Debug, Clone, Default)]
pub(crate) struct SecondaryMutationSet {
    targets: Vec<SecondaryMutationTarget>,
}

/// Transaction-owned foreground secondary work with a terminal prepared state.
#[derive(Debug, Default)]
pub(crate) struct SecondaryMutationRuntime {
    state: SecondaryMutationRuntimeState,
    /// Build deltas every flush staged, recorded once the transaction
    /// commits (see [`delta_ledger`]).
    staged: delta_ledger::StagedBuildDeltas,
}

#[derive(Debug, Default)]
enum SecondaryMutationRuntimeState {
    #[default]
    Collecting,
    Pending(Vec<PendingSecondaryMutation>),
    Prepared,
}

#[derive(Debug)]
struct PendingSecondaryMutation {
    scope: DataScope,
    target: usize,
    entity: IndexEntity,
    old_value: Option<CanonicalSecondaryValue>,
    new_value: Option<CanonicalSecondaryValue>,
}

impl SecondaryMutationRuntime {
    /// Collects exact routed projections without touching storage.
    pub(crate) fn collect(
        &mut self,
        scope: DataScope,
        mutations: &SecondaryMutationSet,
        routes: &super::mutation_catalog::RoutedMutationTargets<'_>,
        transition: &super::graph_mutation::GraphMutationTransition,
    ) -> Result<()> {
        if matches!(self.state, SecondaryMutationRuntimeState::Prepared) {
            return Err(HelixDbError::InvariantViolation(
                "prepared secondary mutation runtime cannot collect another mutation".to_string(),
            ));
        }
        let entity = transition.entity().index_entity();
        let before = transition.before().map_or(
            &[][..],
            super::graph_mutation::CanonicalPropertyRow::properties,
        );
        let after = transition.after().map_or(
            &[][..],
            super::graph_mutation::CanonicalPropertyRow::properties,
        );
        for ordinal in routes.iter().filter_map(|target| match target {
            super::mutation_catalog::MutationRouteTarget::Secondary(ordinal) => Some(ordinal),
            super::mutation_catalog::MutationRouteTarget::Vector(_)
            | super::mutation_catalog::MutationRouteTarget::TextBuilding(_)
            | super::mutation_catalog::MutationRouteTarget::TextActive(_)
            | super::mutation_catalog::MutationRouteTarget::SubstringBuilding(_)
            | super::mutation_catalog::MutationRouteTarget::SubstringActive(_) => None,
        }) {
            let target = mutations.targets.get(ordinal).ok_or_else(|| {
                corruption("secondary mutation route named a target outside its catalog")
            })?;
            let old_value = match canonical_value(&target.definition, before, entity.id) {
                Ok(value) => value,
                // While a build records deltas, an entity whose value the index
                // cannot hold blocks that build and never had an entry, so changing
                // or deleting it removes nothing. An active index holds no such value.
                Err(_) if matches!(target.mode, SecondaryMutationMode::RecordBuildDelta) => None,
                Err(error) => {
                    return Err(mutation_value_error(&target.definition, entity.id, error))
                }
            };
            let new_value = storable_value(
                scope,
                target.index_id,
                target.generation,
                &target.definition,
                after,
                entity.id,
            )
            .map_err(|error| mutation_value_error(&target.definition, entity.id, error))?;
            if old_value == new_value {
                continue;
            }
            let pending = PendingSecondaryMutation {
                scope,
                target: ordinal,
                entity,
                old_value,
                new_value,
            };
            match &mut self.state {
                SecondaryMutationRuntimeState::Collecting => {
                    self.state = SecondaryMutationRuntimeState::Pending(vec![pending]);
                }
                SecondaryMutationRuntimeState::Pending(pending_mutations) => {
                    pending_mutations.push(pending);
                }
                SecondaryMutationRuntimeState::Prepared => {
                    unreachable!("the prepared state was rejected before routing")
                }
            }
        }
        Ok(())
    }

    /// Observes exclusive keys once, applies the epoch's changes, and clears
    /// the epoch.
    ///
    /// Non-unique generations take each change in input order. A unique
    /// generation sees only the epoch's final state: an entity's changes
    /// coalesce into one from its value before the epoch to its value after
    /// it (an entity that ends where it began changes nothing), and every
    /// release lands before any claim. A key one entity gives up is then free
    /// to another whatever order the request wrote them in, and only a key two
    /// entities hold once the epoch ends fails, with
    /// [`HelixDbError::UniqueConstraintViolation`].
    pub(crate) async fn flush(
        &mut self,
        transaction: &impl crate::transaction::Mutation,
        mutations: &SecondaryMutationSet,
    ) -> Result<()> {
        let state = std::mem::take(&mut self.state);
        let pending = match state {
            SecondaryMutationRuntimeState::Collecting => return Ok(()),
            SecondaryMutationRuntimeState::Pending(pending) => pending,
            SecondaryMutationRuntimeState::Prepared => {
                self.state = SecondaryMutationRuntimeState::Prepared;
                return Err(HelixDbError::InvariantViolation(
                    "prepared secondary mutation runtime cannot flush another epoch".to_string(),
                ));
            }
        };

        let target_of = |change: &PendingSecondaryMutation| {
            mutations
                .targets
                .get(change.target)
                .ok_or_else(|| corruption("pending secondary mutation lost its catalog target"))
        };
        let mut ordered = Vec::new();
        // In the order each entity first changed, so a duplicate names the
        // entity that claimed first as the key's owner.
        let mut unique = Vec::<PendingSecondaryMutation>::new();
        let mut unique_positions = BTreeMap::new();
        for change in pending {
            // Active unique generations and building ones both enforce
            // uniqueness at write time; see `claim_while_building`.
            if !target_of(&change)?.definition.unique() {
                ordered.push(change);
                continue;
            }
            match unique_positions.entry((change.target, change.entity)) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert(unique.len());
                    unique.push(change);
                }
                std::collections::btree_map::Entry::Occupied(slot) => {
                    let coalesced = &mut unique[*slot.get()];
                    // Each transition starts from the row the previous one
                    // left, so its old value is the previous new value.
                    if coalesced.scope != change.scope || coalesced.new_value != change.old_value {
                        return Err(HelixDbError::InvariantViolation(
                            "an entity's unique secondary changes do not chain".to_string(),
                        ));
                    }
                    coalesced.new_value = change.new_value;
                }
            }
        }
        unique.retain(|change| change.old_value != change.new_value);

        let mut unique_keys = Vec::new();
        for change in &unique {
            tokio::task::consume_budget().await;
            let target = target_of(change)?;
            for value in [change.old_value.as_ref(), change.new_value.as_ref()]
                .into_iter()
                .flatten()
            {
                let key = secondary_entry_key(
                    change.scope,
                    target.index_id,
                    target.generation,
                    &target.definition,
                    value.clone(),
                    change.entity.id,
                )?;
                // A building generation's previous value may be one whose
                // entry storage could never write; it holds no claim.
                if key.len() <= STORAGE_KEY_MAX_LEN {
                    unique_keys.push(key);
                }
            }
        }
        unique_keys.sort_unstable();
        unique_keys.dedup();
        let unique_values = if unique_keys.is_empty() {
            Vec::new()
        } else {
            transaction.multi_get(&unique_keys).await?
        };
        let mut unique_overlay = unique_keys
            .into_iter()
            .zip(unique_values)
            .collect::<BTreeMap<_, _>>();

        let mut bitmap_changes = BTreeMap::<Bytes, BTreeMap<u64, bool>>::new();
        for change in ordered {
            tokio::task::consume_budget().await;
            let target = target_of(&change)?;
            match target.mode {
                SecondaryMutationMode::RecordBuildDelta => {
                    stage_secondary_build_delta(
                        transaction,
                        change.scope,
                        target,
                        change.entity,
                        change.old_value,
                        &mut self.staged,
                    )
                    .await?;
                }
                SecondaryMutationMode::MaintainActive => {
                    if definition_uses_equality_bitmap(&target.definition) {
                        if let Some(old_value) = change.old_value {
                            let key = secondary_entry_key(
                                change.scope,
                                target.index_id,
                                target.generation,
                                &target.definition,
                                old_value,
                                change.entity.id,
                            )?;
                            bitmap_changes
                                .entry(key)
                                .or_default()
                                .insert(change.entity.id.get(), false);
                        }
                        if let Some(new_value) = change.new_value {
                            let key = secondary_entry_key(
                                change.scope,
                                target.index_id,
                                target.generation,
                                &target.definition,
                                new_value,
                                change.entity.id,
                            )?;
                            bitmap_changes
                                .entry(key)
                                .or_default()
                                .insert(change.entity.id.get(), true);
                        }
                    } else {
                        apply_active_change_from_overlay(
                            transaction,
                            change.scope,
                            target,
                            change.entity.id,
                            change.old_value,
                            change.new_value,
                            &mut unique_overlay,
                        )?;
                    }
                }
            }
        }
        stage_bitmap_changes(transaction, &bitmap_changes)?;

        for change in &unique {
            tokio::task::consume_budget().await;
            let target = target_of(change)?;
            match target.mode {
                SecondaryMutationMode::RecordBuildDelta => {
                    release_while_building(
                        transaction,
                        change.scope,
                        target,
                        change.entity,
                        change.old_value.clone(),
                        &mut unique_overlay,
                    )
                    .await?;
                }
                SecondaryMutationMode::MaintainActive => {
                    apply_active_change_from_overlay(
                        transaction,
                        change.scope,
                        target,
                        change.entity.id,
                        change.old_value.clone(),
                        None,
                        &mut unique_overlay,
                    )?;
                }
            }
        }
        for change in unique {
            tokio::task::consume_budget().await;
            let target = target_of(&change)?;
            match target.mode {
                SecondaryMutationMode::RecordBuildDelta => {
                    claim_while_building(
                        transaction,
                        change.scope,
                        target,
                        change.entity,
                        change.new_value,
                        &mut unique_overlay,
                        &mut self.staged,
                    )
                    .await?;
                }
                SecondaryMutationMode::MaintainActive => {
                    apply_active_change_from_overlay(
                        transaction,
                        change.scope,
                        target,
                        change.entity.id,
                        None,
                        change.new_value,
                        &mut unique_overlay,
                    )?;
                }
            }
        }
        Ok(())
    }

    /// Flushes the final epoch and seals the runtime for commit.
    pub(crate) async fn prepare(
        &mut self,
        transaction: &impl crate::transaction::Mutation,
        mutations: &SecondaryMutationSet,
    ) -> Result<()> {
        self.flush(transaction, mutations).await?;
        self.state = SecondaryMutationRuntimeState::Prepared;
        Ok(())
    }

    /// Consumes only a runtime that completed final preparation, returning
    /// the build deltas it staged for the commit to record.
    pub(crate) fn consume_prepared(self) -> Result<delta_ledger::StagedBuildDeltas> {
        match self.state {
            SecondaryMutationRuntimeState::Prepared => Ok(self.staged),
            SecondaryMutationRuntimeState::Collecting
            | SecondaryMutationRuntimeState::Pending(_) => Err(HelixDbError::InvariantViolation(
                "secondary mutation runtime reached commit before prepare".to_string(),
            )),
        }
    }
}

impl SecondaryMutationSet {
    /// Returns an empty set for focused configured-index tests.
    #[cfg(test)]
    pub(crate) const fn empty() -> Self {
        Self {
            targets: Vec::new(),
        }
    }

    /// Counts classified records for the one-scan catalog contract.
    #[cfg(test)]
    pub(super) const fn catalog_entry_count(&self) -> usize {
        self.targets.len()
    }

    /// Classifies one same-snapshot canonical secondary record.
    pub(super) fn include_catalog_entry(
        &mut self,
        entry: super::mutation_catalog::MutationCatalogEntry<'_>,
    ) -> Result<usize> {
        let (record, mode) = match entry {
            super::mutation_catalog::MutationCatalogEntry::Building(record) => {
                (record, SecondaryMutationMode::RecordBuildDelta)
            }
            super::mutation_catalog::MutationCatalogEntry::Active { record, handle } => {
                if !matches!(handle, ActiveIndexHandle::Secondary { .. }) {
                    return Err(corruption(
                        "active secondary record carried another family handle",
                    ));
                }
                (record, SecondaryMutationMode::MaintainActive)
            }
        };
        let ValidatedDynamicIndexDefinition::Secondary(definition) = record.definition() else {
            return Err(corruption(
                "secondary mutation classifier received another family",
            ));
        };
        let ordinal = self.targets.len();
        self.targets.push(SecondaryMutationTarget {
            index_id: record.index_id(),
            generation: record.state().generation(),
            definition: definition.clone(),
            mode,
        });
        Ok(ordinal)
    }
}

/// Loads every secondary generation whose state requires mutation work.
///
/// The scan belongs to the caller's serializable graph transaction. Canonical
/// rows read here therefore conflict with a concurrent activate/drop revision,
/// and `Aborting`/`Dropping` generations cannot accidentally receive new work.
#[cfg(any(test, feature = "index-lifecycle-testing"))]
pub(crate) async fn load_mutation_set(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
) -> Result<SecondaryMutationSet> {
    let logical_prefix = ScopedKey::logical_prefix(RecordKind::IndexRecord);
    let physical_prefix = IndexKey::data_prefix(scope, logical_prefix);
    let mut rows = transaction.scan_prefix(&physical_prefix, ..).await?;
    let mut mutations = SecondaryMutationSet::default();
    while let Some(row) = rows.next().await? {
        let IndexKey::Data {
            kind: ScopedKey::IndexRecord(key),
            ..
        } = IndexKey::parse_from_slice(scope, &row.key)?
        else {
            return Err(corruption(
                "secondary mutation catalog prefix yielded another key kind",
            ));
        };
        let record = decode_index_record(&row.value)?;
        if key.identity != *record.identity() {
            return Err(corruption(
                "secondary mutation catalog key/value identity mismatch",
            ));
        }
        match record.definition() {
            ValidatedDynamicIndexDefinition::Secondary(_) => {}
            ValidatedDynamicIndexDefinition::Vector(_)
            | ValidatedDynamicIndexDefinition::Text(_)
            | ValidatedDynamicIndexDefinition::Substring(_) => {
                continue;
            }
        }
        let active_handle = match record.state() {
            IndexStateV2::Building { .. } => None,
            IndexStateV2::Active { .. } => Some(
                ActiveIndexHandle::try_from_record(scope, &record).ok_or_else(|| {
                    corruption("active secondary record did not project a handle")
                })?,
            ),
            IndexStateV2::Aborting { .. }
            | IndexStateV2::Dropping { .. }
            | IndexStateV2::Dropped { .. } => continue,
        };
        let entry = match active_handle.as_ref() {
            Some(handle) => super::mutation_catalog::MutationCatalogEntry::Active {
                record: &record,
                handle,
            },
            None => super::mutation_catalog::MutationCatalogEntry::Building(&record),
        };
        let _ = mutations.include_catalog_entry(entry)?;
    }
    Ok(mutations)
}

/// Maintains every V2 secondary generation affected by one graph entity.
///
/// `before` and `after` are complete authoritative property sets. Passing both
/// makes label moves, property deletion, and entity deletion the same closed
/// operation instead of separate optional flags.
///
/// Returns the build deltas it staged, which the caller records once the
/// transaction commits, through its mutation permit or
/// [`delta_ledger::DeltaLedgers::record`].
#[cfg(any(test, feature = "index-lifecycle-testing"))]
pub(crate) async fn maintain_entity(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    mutations: &SecondaryMutationSet,
    entity_kind: IndexElementKind,
    entity_id: u64,
    before: &[Property],
    after: &[Property],
) -> Result<delta_ledger::StagedBuildDeltas> {
    let entity_id = IndexEntityId::new(entity_id);
    let mut staged = delta_ledger::StagedBuildDeltas::default();
    for target in mutations
        .targets
        .iter()
        .filter(|target| target.definition.element_kind() == entity_kind)
    {
        let old_value = match canonical_value(&target.definition, before, entity_id) {
            Ok(value) => value,
            // While a build records deltas, an entity whose value the index
            // cannot hold blocks that build and never had an entry, so changing
            // or deleting it removes nothing. An active index holds no such value.
            Err(_) if matches!(target.mode, SecondaryMutationMode::RecordBuildDelta) => None,
            Err(error) => return Err(mutation_value_error(&target.definition, entity_id, error)),
        };
        let new_value = storable_value(
            scope,
            target.index_id,
            target.generation,
            &target.definition,
            after,
            entity_id,
        )
        .map_err(|error| mutation_value_error(&target.definition, entity_id, error))?;
        if old_value == new_value {
            continue;
        }
        match target.mode {
            SecondaryMutationMode::MaintainActive => {
                apply_active_change(transaction, scope, target, entity_id, old_value, new_value)
                    .await?;
            }
            SecondaryMutationMode::RecordBuildDelta => {
                let entity = IndexEntity {
                    kind: entity_kind,
                    id: entity_id,
                };
                if target.definition.unique() {
                    let mut keys = Vec::new();
                    for value in [old_value.as_ref(), new_value.as_ref()]
                        .into_iter()
                        .flatten()
                    {
                        let key = secondary_entry_key(
                            scope,
                            target.index_id,
                            target.generation,
                            &target.definition,
                            value.clone(),
                            entity_id,
                        )?;
                        if key.len() <= STORAGE_KEY_MAX_LEN {
                            keys.push(key);
                        }
                    }
                    keys.sort_unstable();
                    keys.dedup();
                    let values = transaction.multi_get(&keys).await?;
                    let mut overlay = keys.into_iter().zip(values).collect();
                    release_while_building(
                        transaction,
                        scope,
                        target,
                        entity,
                        old_value,
                        &mut overlay,
                    )
                    .await?;
                    claim_while_building(
                        transaction,
                        scope,
                        target,
                        entity,
                        new_value,
                        &mut overlay,
                        &mut staged,
                    )
                    .await?;
                } else {
                    stage_secondary_build_delta(
                        transaction,
                        scope,
                        target,
                        entity,
                        old_value,
                        &mut staged,
                    )
                    .await?;
                }
            }
        }
    }
    Ok(staged)
}

/// Releases what one write's entity may hold in a building unique
/// generation: the first half of keeping its claims current, so a duplicate
/// fails when it is written rather than blocking the build later.
/// [`claim_while_building`] is the second half.
///
/// A claim is the generation's ordinary unique entry, so activation needs no
/// conversion. The entity's lifecycle rows name every entry it may hold (the
/// old value, its delta's before-image, its applied-state row's value); each
/// that names the entity is deleted, and so is the applied-state row.
///
/// A flush releases every entity of its epoch before any of them claims, so
/// a key one entity gives up is free to another whatever order the request
/// wrote them in.
async fn release_while_building(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    target: &SecondaryMutationTarget,
    entity: IndexEntity,
    old_value: Option<CanonicalSecondaryValue>,
    unique_overlay: &mut BTreeMap<Bytes, Option<Bytes>>,
) -> Result<()> {
    assert!(
        target.definition.unique(),
        "only unique generations release claims while building"
    );
    let lane = definition_lane(&target.definition);
    let state_key = IndexEntityStateKey {
        index_id: target.index_id,
        generation: target.generation,
        entity,
    };
    let delta_key = scoped_index_key(scope, ScopedKey::BuildDelta(state_key));
    let recorded = match transaction.get(&delta_key).await? {
        Some(existing) => match decode_delta(scope, &delta_key, &existing)?.1.state {
            CoalescedBuildDeltaState::SecondaryBefore(before) => before,
            CoalescedBuildDeltaState::Marker => None,
            CoalescedBuildDeltaState::VectorBefore(_) => {
                return Err(corruption(
                    "secondary build delta contains vector recovery state",
                ));
            }
        },
        None => None,
    };
    let applied_key = scoped_index_key(scope, ScopedKey::AppliedState(state_key));
    let applied = match transaction.get(&applied_key).await? {
        Some(row) => {
            let (_, applied) = decode_applied(scope, &applied_key, &row)?;
            let AppliedFamilyState::Secondary(value) = applied.state else {
                return Err(corruption(
                    "secondary applied state contains another family's value",
                ));
            };
            value
        }
        None => None,
    };
    // Deleted even when absent: every build step that gives the entity an
    // entry reads this row through its transaction, so a step that read the
    // entity's source before this write commits conflicts on the delete
    // instead of recording a value this write already released.
    transaction.delete(applied_key)?;
    let mut released = Vec::with_capacity(3);
    for value in [old_value, recorded, applied].into_iter().flatten() {
        if released.contains(&value) {
            continue;
        }
        let key = secondary_entry_key(
            scope,
            target.index_id,
            target.generation,
            &target.definition,
            value.clone(),
            entity.id,
        )?;
        released.push(value);
        if key.len() > STORAGE_KEY_MAX_LEN {
            continue;
        }
        let observed = match unique_overlay.get(&key) {
            Some(observed) => observed.clone(),
            None => transaction.get(&key).await?,
        };
        let owner = observed
            .as_ref()
            .map(|value| {
                decode_secondary_entry_value(target.index_id, target.generation, lane, value)
            })
            .transpose()?;
        if owner == Some(entity.id) {
            transaction.delete(key.clone())?;
            unique_overlay.insert(key, None);
        } else {
            unique_overlay.insert(key, observed);
        }
    }
    Ok(())
}

/// Claims one write's new value in a building unique generation, after
/// [`release_while_building`] released what its entity held, and records the
/// new value as the entity's delta before-image.
///
/// The generation then holds exactly the entity's new value. Catch-up
/// reconciles the entity from a before-image that is exactly what the
/// generation holds, and so does a binary that predates claims, which never
/// writes entries itself: rolling back cannot leave a claim no delta
/// accounts for.
///
/// Another entity's entry on the new value rejects the write only while that
/// entity's authoritative row, read through this transaction, still holds
/// the value. An owner that moved away left a stale claim, which this write
/// takes over, deleting the owner's applied-state row as a build step's
/// takeover does; the owner's pending delta then reconciles it. An owner
/// with no pending delta is corruption: every write that moves a claimed
/// entity records one. Every row the write decides on is read through the
/// transaction, and the entity's applied-state row, which every step that
/// reconciles the entity reads, is always written, so a racing write or
/// build step makes one of them retry. A value held only by an entity the
/// build has not scanned yet has no entry to find; the build blocks on that
/// duplicate when its scan reaches the entity.
///
/// The delta key joins `staged`, for the commit to record.
async fn claim_while_building(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    target: &SecondaryMutationTarget,
    entity: IndexEntity,
    new_value: Option<CanonicalSecondaryValue>,
    unique_overlay: &mut BTreeMap<Bytes, Option<Bytes>>,
    staged: &mut delta_ledger::StagedBuildDeltas,
) -> Result<()> {
    assert!(
        target.definition.unique(),
        "only unique generations take claims while building"
    );
    let lane = definition_lane(&target.definition);
    let state_key = |entity| IndexEntityStateKey {
        index_id: target.index_id,
        generation: target.generation,
        entity,
    };
    'claim: {
        let Some(new_value) = new_value.as_ref() else {
            break 'claim;
        };
        let key = secondary_entry_key(
            scope,
            target.index_id,
            target.generation,
            &target.definition,
            new_value.clone(),
            entity.id,
        )?;
        let owner = unique_overlay
            .get(&key)
            .ok_or_else(|| {
                corruption("building unique claim was not included in its observation batch")
            })?
            .as_ref()
            .map(|value| {
                decode_secondary_entry_value(target.index_id, target.generation, lane, value)
            })
            .transpose()?;
        'verify_owner: {
            let Some(owner) = owner.filter(|owner| *owner != entity.id) else {
                break 'verify_owner;
            };
            let owner_entity = IndexEntity {
                kind: entity.kind,
                id: owner,
            };
            let owner_value =
                read_authoritative_properties(transaction, scope, &target.definition, owner_entity)
                    .await?
                    .and_then(|properties| {
                        canonical_value(&target.definition, &properties, owner)
                            .ok()
                            .flatten()
                    });
            if owner_value.as_ref() == Some(new_value) {
                return Err(HelixDbError::UniqueConstraintViolation {
                    element: target.definition.element_kind().into(),
                    label: target.definition.label().as_str().to_string(),
                    property: target.definition.property().as_str().to_string(),
                    value: "<hashed secondary value>".to_string(),
                    existing_id: owner.get(),
                    attempted_id: entity.id.get(),
                });
            }
            // Every write that moves a claimed or reconciled entity records
            // a delta, so a stale claim always has one pending.
            if transaction
                .get(scoped_index_key(
                    scope,
                    ScopedKey::BuildDelta(state_key(owner_entity)),
                ))
                .await?
                .is_none()
            {
                return Err(corruption(
                    "a unique secondary owner left its value without a pending delta",
                ));
            }
            transaction.delete(scoped_index_key(
                scope,
                ScopedKey::AppliedState(state_key(owner_entity)),
            ))?;
        }
        let value = encode_secondary_entry(&SecondaryEntryValue {
            index_id: target.index_id,
            generation: target.generation,
            lane,
            entity_id: entity.id,
        });
        transaction.put(key.clone(), value.clone())?;
        unique_overlay.insert(key, Some(value));
    }
    let delta_key = scoped_index_key(scope, ScopedKey::BuildDelta(state_key(entity)));
    let value = CoalescedBuildDeltaValue {
        index_id: target.index_id,
        generation: target.generation,
        entity_kind: entity.kind,
        entity_id: entity.id,
        state: CoalescedBuildDeltaState::SecondaryBefore(new_value),
    };
    transaction.put(delta_key.clone(), encode_build_delta(&value))?;
    staged.push(
        delta_ledger::DeltaGeneration {
            scope,
            index_id: target.index_id,
            generation: target.generation,
        },
        delta_key,
    );
    Ok(())
}

/// Preserves the original secondary value across repeated coalesced
/// mutations; the delta key joins `staged`, for the commit to record.
async fn stage_secondary_build_delta(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    target: &SecondaryMutationTarget,
    entity: IndexEntity,
    initial_before: Option<CanonicalSecondaryValue>,
    staged: &mut delta_ledger::StagedBuildDeltas,
) -> Result<()> {
    let key = scoped_index_key(
        scope,
        ScopedKey::BuildDelta(IndexEntityStateKey {
            index_id: target.index_id,
            generation: target.generation,
            entity,
        }),
    );
    let state = match transaction.get(&key).await? {
        Some(existing) => decode_delta(scope, &key, &existing)?.1.state,
        None => CoalescedBuildDeltaState::SecondaryBefore(initial_before),
    };
    let value = CoalescedBuildDeltaValue {
        index_id: target.index_id,
        generation: target.generation,
        entity_kind: entity.kind,
        entity_id: entity.id,
        state,
    };
    transaction.put(key.clone(), encode_build_delta(&value))?;
    staged.push(
        delta_ledger::DeltaGeneration {
            scope,
            index_id: target.index_id,
            generation: target.generation,
        },
        key,
    );
    Ok(())
}

/// Captures the stable inclusive source key stored in a new secondary build.
///
/// ID allocators lease ranges, so the durable exclusive watermark may be ahead
/// of the last materialized entity. That is safe: the builder scans only rows
/// present in its snapshot, while same-transaction deltas cover later writes
/// at or below the captured ceiling.
#[cfg(test)]
pub(crate) async fn capture_source_upper_bound(
    reader: &(impl DbReadOps + Sync),
    scope: DataScope,
    definition: &ValidatedSecondaryIndexDefinition,
) -> Result<IndexCursor> {
    super::lifecycle::capture_source_upper_bound(reader, scope, definition.element_kind()).await
}

#[async_trait]
impl IndexOperationDriver for SecondaryIndexDriver {
    fn family(&self) -> IndexOperationFamily {
        IndexOperationFamily::Secondary
    }

    async fn acquire_step_permit(
        &self,
        db: &slatedb::Db,
        scope: DataScope,
        operation: &IndexOperationRecord,
    ) -> Result<Box<dyn IndexOperationStepPermit>> {
        let gate = match operation.progress() {
            // Constructing builds take their permit in `prepare_step`.
            IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(_)) => {
                StepGate::None
            }
            // Abort and cleanup delete rows of a generation that is not
            // Active: writers stay fenced, planning continues.
            IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Aborting(_))
            | IndexOperationProgress::SecondaryCleanup(_) => StepGate::WriteFence,
            IndexOperationProgress::VectorBuild(_)
            | IndexOperationProgress::TextBuild(_)
            | IndexOperationProgress::VectorCleanup(_)
            | IndexOperationProgress::TextCleanup(_) => {
                return Err(corruption(
                    "secondary driver received another family progress",
                ));
            }
        };
        self.scope_gates.step_permit(db, scope, gate).await
    }

    /// Prepares one build step with the narrowest coordination it needs.
    ///
    /// Scan coordinates through its own transaction. Catch-up and activation
    /// must end with the delta prefix empty, so once the backlog is within
    /// their reach they fence writers and drain what the writes they waited
    /// for left behind before the step's own transaction opens. Validation
    /// only keeps the backlog within [`GATED_BACKLOG_BATCHES`] while it
    /// releases rows without fencing anyone, and fences writers for one batch
    /// once it stops making progress (see [`PREPARATIONS_BEFORE_FENCE`]).
    /// Only activation takes the catalog gate: no other step changes the
    /// Active index set, so planning and reads continue through them.
    ///
    /// A larger backlog is reconciled by exact keys while writes continue.
    /// Catch-up observes it before the gate and again once the gate is held,
    /// so a catch-up step never stalls writers for more than its reach.
    /// Activation's permit also stops planning, so it reconciles all but
    /// [`ACTIVATION_BACKLOG_BATCHES`] by exact keys first, while the backlog
    /// keeps shrinking and for at most [`PREPARATIONS_BEFORE_FENCE`]
    /// preparations, and checks before it takes the permit that every
    /// applied row left awaits a drain.
    ///
    /// Every backlog observation goes through the generation's
    /// [`delta_ledger`], so none rescans deltas an earlier one passed. Once
    /// the permit is held, no writer holds its mutation permit, so the
    /// backlog only shrinks: the gated drains observe and reconcile it one
    /// reach at a time until an observation within its reach reads every
    /// pending delta, which keeps memory within one reach however large the
    /// backlog under the permit is.
    async fn prepare_step(
        &self,
        db: &slatedb::Db,
        scope: DataScope,
        operation: &IndexOperationRecord,
        limits: SearchIndexBatchLimits,
    ) -> Result<PreparedIndexOperationStep> {
        let ledgers = self.scope_gates.delta_ledgers();
        let generation = delta_ledger::DeltaGeneration {
            scope,
            index_id: operation.index_id(),
            generation: operation.generation(),
        };
        let IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(stage)) =
            operation.progress()
        else {
            self.reset_stalled_preparations(operation);
            ledgers.forget(generation);
            let permit = self.acquire_step_permit(db, scope, operation).await?;
            return Ok(PreparedIndexOperationStep::driver_owned(
                self.family(),
                permit,
            ));
        };
        let exact = |keys| {
            PreparedIndexOperationStep::secondary(
                Box::new(()),
                PreparedSecondaryOperationStep {
                    step: PreparedSecondaryStep::Exact { keys },
                },
            )
        };
        let observe = |reach| ledgers.observe(db, generation, limits, reach);
        // Only scan and validation keep a stall count.
        if matches!(
            stage,
            SecondaryBuildStage::CatchUp(_) | SecondaryBuildStage::Activate(_)
        ) {
            self.stalled_preparations
                .lock()
                .remove(&operation.operation_id());
        }
        let (counters, disposition, gate) = match stage {
            SecondaryBuildStage::Scan(progress) => {
                let gate = if self
                    .preparation_stalled(operation, StallPoint::Scan(progress.cursor.clone()))
                {
                    StepGate::WriteFence
                } else {
                    StepGate::None
                };
                return Ok(PreparedIndexOperationStep::driver_owned(
                    self.family(),
                    self.scope_gates.step_permit(db, scope, gate).await?,
                ));
            }
            SecondaryBuildStage::CatchUp(progress) => {
                let backlog = observe(delta_ledger::Reach::Batches(GATED_BACKLOG_BATCHES)).await?;
                if backlog.exceeds(limits, GATED_BACKLOG_BATCHES) {
                    return Ok(exact(first_batch(&backlog, scope, operation, limits)?));
                }
                (
                    progress.counters,
                    AppliedStateDisposition::Retain,
                    StepGate::WriteFence,
                )
            }
            SecondaryBuildStage::Validate(progress) => {
                if self
                    .preparation_stalled(operation, StallPoint::Validate(progress.cursor.clone()))
                {
                    (
                        progress.counters,
                        AppliedStateDisposition::Release,
                        StepGate::WriteFence,
                    )
                } else {
                    let backlog =
                        observe(delta_ledger::Reach::Batches(GATED_BACKLOG_BATCHES)).await?;
                    if backlog.exceeds(limits, GATED_BACKLOG_BATCHES) {
                        return Ok(exact(first_batch(&backlog, scope, operation, limits)?));
                    }
                    let batch = observe_validation_batch(
                        db,
                        scope,
                        operation,
                        progress.cursor.as_ref(),
                        limits,
                    )
                    .await?;
                    return Ok(PreparedIndexOperationStep::secondary(
                        Box::new(()),
                        PreparedSecondaryOperationStep {
                            step: PreparedSecondaryStep::Validate {
                                counters: progress.counters,
                                batch,
                            },
                        },
                    ));
                }
            }
            SecondaryBuildStage::Activate(progress) => {
                // Counted as far as the gated reach, so a shrinking backlog
                // shows even while it is beyond activation's.
                let backlog = observe(delta_ledger::Reach::Batches(GATED_BACKLOG_BATCHES)).await?;
                let counted =
                    (!backlog.exceeds(limits, GATED_BACKLOG_BATCHES)).then_some(backlog.rows.len());
                if backlog.exceeds(limits, ACTIVATION_BACKLOG_BATCHES)
                    && self.activation_drains_again(operation, counted)
                {
                    return Ok(exact(first_batch(&backlog, scope, operation, limits)?));
                }
                self.reset_stalled_preparations(operation);
                ensure_applied_state_awaits_drains(db, scope, operation).await?;
                (
                    progress.counters,
                    AppliedStateDisposition::Release,
                    StepGate::Lifecycle,
                )
            }
        };
        let permit = self.scope_gates.step_permit(db, scope, gate).await?;
        // Writes that committed while the permit was awaited may have taken
        // a catch-up backlog past the gated reach. A stalled validation and
        // activation drain it regardless, a reach at a time: they fence
        // writers to finish.
        let backlog = observe(delta_ledger::Reach::Batches(GATED_BACKLOG_BATCHES)).await?;
        if backlog.exceeds(limits, GATED_BACKLOG_BATCHES)
            && matches!(stage, SecondaryBuildStage::CatchUp(_))
        {
            drop(permit);
            return Ok(exact(first_batch(&backlog, scope, operation, limits)?));
        }
        let (counters, drained_through, deltas) = drain_backlog_under_gate(
            db,
            ledgers,
            generation,
            operation,
            counters,
            limits,
            disposition,
            backlog,
        )
        .await?;
        if matches!(stage, SecondaryBuildStage::Activate(_)) {
            // A committed activation leaves nothing for the ledger to track;
            // one that does not commit starts its next observation again
            // from one full scan.
            ledgers.forget(generation);
        }
        let step = match stage {
            SecondaryBuildStage::Validate(progress) => PreparedSecondaryStep::Validate {
                counters,
                batch: observe_validation_batch(
                    db,
                    scope,
                    operation,
                    progress.cursor.as_ref(),
                    limits,
                )
                .await?,
            },
            SecondaryBuildStage::Scan(_)
            | SecondaryBuildStage::CatchUp(_)
            | SecondaryBuildStage::Activate(_) => PreparedSecondaryStep::Gated {
                counters,
                drained_through,
                deltas,
            },
        };
        Ok(PreparedIndexOperationStep::secondary(
            permit,
            PreparedSecondaryOperationStep { step },
        ))
    }

    async fn step(
        &self,
        db: &slatedb::Db,
        transaction: &DbTransaction,
        scope: DataScope,
        operation: &IndexOperationRecord,
        _preparation: DriverPreparation<'_>,
        limits: SearchIndexBatchLimits,
    ) -> Result<IndexOperationStepExecution> {
        let record = load_operation_index(transaction, scope, operation).await?;
        let ValidatedDynamicIndexDefinition::Secondary(definition) = record.definition() else {
            return Err(corruption("secondary operation loaded another family"));
        };
        let result = match operation.progress() {
            IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(stage)) => {
                step_build(
                    db,
                    transaction,
                    scope,
                    operation,
                    definition,
                    stage,
                    limits,
                    self.scan_tuning,
                )
                .await
            }
            IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Aborting(progress)) => {
                step_cleanup(
                    transaction,
                    scope,
                    operation,
                    definition,
                    progress,
                    true,
                    limits,
                )
                .await
            }
            IndexOperationProgress::SecondaryCleanup(progress) => {
                step_cleanup(
                    transaction,
                    scope,
                    operation,
                    definition,
                    progress,
                    false,
                    limits,
                )
                .await
            }
            IndexOperationProgress::VectorBuild(_)
            | IndexOperationProgress::TextBuild(_)
            | IndexOperationProgress::VectorCleanup(_)
            | IndexOperationProgress::TextCleanup(_) => Err(corruption(
                "secondary driver received another family progress",
            )),
        }?;
        Ok(IndexOperationStepExecution::new(result))
    }

    /// Drops a blocked build's delta ledger: the build waits for a retry or
    /// an abort, while writes would keep growing a ledger nothing observes.
    /// A retried build starts again from one scan of its prefix.
    async fn after_commit(
        &self,
        scope: DataScope,
        _index: &IndexRecordV2,
        operation: &IndexOperationRecord,
        committed: CommittedOperationStep,
        _state: Option<CommittedStepState>,
    ) {
        if committed != CommittedOperationStep::Blocked {
            return;
        }
        self.scope_gates
            .delta_ledgers()
            .forget(delta_ledger::DeltaGeneration {
                scope,
                index_id: operation.index_id(),
                generation: operation.generation(),
            });
    }
}

/// Catch-up backlogs of up to this many batches drain while the step fences
/// writers; larger ones, and validation's, are reconciled by exact keys while
/// writes continue.
///
/// A catch-up step therefore stalls the scope's writers for at most this
/// many batches of deltas, measured by entity count and input bytes; output
/// budgets may split them into more transactions. Validation keeps the
/// backlog within this reach. An inflow faster than one exact batch per
/// step, such as several builds sharing one write stream, still converges
/// once its backlog falls within this reach, and validation fences writers
/// once it stops progressing.
const GATED_BACKLOG_BATCHES: usize = 8;

/// Batches of deltas activation leaves for its lifecycle permit.
///
/// The permit stops planning and every writer of the scope, so activation
/// reconciles what validation left beyond this by exact keys first, and then
/// holds the permit for about this many batches plus what the writes it
/// waited for added.
const ACTIVATION_BACKLOG_BATCHES: usize = 1;

/// The keys of an observed backlog's first batch: its smallest keys, as many
/// as one batch of `limits` admits, and always at least one, even a delta
/// larger than a whole batch, so exact catch-up reconciles it or reports it
/// oversized.
fn first_batch(
    backlog: &delta_ledger::ObservedBacklog,
    scope: DataScope,
    operation: &IndexOperationRecord,
    limits: SearchIndexBatchLimits,
) -> Result<Vec<IndexEntityStateKey>> {
    let mut batch_input_bytes = 0_u64;
    backlog
        .rows
        .iter()
        .take(limits.max_entities().get())
        .enumerate()
        .take_while(|(index, (key, value))| {
            let row_input_bytes =
                u64::try_from(key.len().saturating_add(value.len())).unwrap_or(u64::MAX);
            batch_input_bytes = batch_input_bytes.saturating_add(row_input_bytes);
            *index == 0 || batch_input_bytes <= limits.max_input_bytes().get()
        })
        .map(|(_, (key, value))| {
            let (entity, value) = decode_delta(scope, key, value)?;
            if value.index_id != operation.index_id() || value.generation != operation.generation()
            {
                return Err(corruption(
                    "prepared secondary delta escaped its operation generation",
                ));
            }
            Ok(IndexEntityStateKey {
                index_id: value.index_id,
                generation: value.generation,
                entity,
            })
        })
        .collect()
}

/// Drains every pending delta in bounded transactions of their own while the
/// caller fences the scope's writers (the write fence or lifecycle permit).
///
/// `backlog` is an observation taken under that permit to
/// [`GATED_BACKLOG_BATCHES`]. No writer records a delta while the permit is
/// held, so the backlog only shrinks: the drain reconciles the observed
/// deltas, observes the next reach through the generation's ledger, and so
/// on until an observation within its reach, which read every pending delta
/// (see [`delta_ledger`]). Memory therefore stays within one reach of
/// deltas however large the backlog under the permit is. Within each reach,
/// each transaction runs until it has passed every key or a budget of
/// `limits` stops it, and resumes after the last delta the previous one
/// reconciled, so none reads a key again. Draining to the end, rather than
/// estimating what the step's own transaction can finish, keeps every
/// budget in charge: the step then finds nothing left and moves on. Each
/// transaction re-reads the claimed operation, so an abort or a newer claim
/// makes it fail instead of commit. A drain that blocks commits the
/// reconciliations before the blocked entity and stops, which leaves that
/// entity first for the step to block on durably.
///
/// Returns the counters the step continues from, the last delta key a
/// committed drain of the last reach reconciled, which the step's own drain
/// resumes after, and that reach's delta keys. Counters are persisted only
/// with the step's checkpoint, so a step that does not commit after these
/// drains did (a lost conflict, a crash) leaves their committed work
/// uncounted. Counters are progress telemetry; no lifecycle decision reads
/// them.
#[allow(
    clippy::too_many_arguments,
    reason = "a gated drain binds its storage, ledgers, generation, operation, counters, budgets, disposition, and first observation"
)]
async fn drain_backlog_under_gate(
    db: &slatedb::Db,
    ledgers: &delta_ledger::DeltaLedgers,
    generation: delta_ledger::DeltaGeneration,
    operation: &IndexOperationRecord,
    mut counters: OperationCounters,
    limits: SearchIndexBatchLimits,
    disposition: AppliedStateDisposition,
    mut backlog: delta_ledger::ObservedBacklog,
) -> Result<(OperationCounters, Option<Bytes>, GatedDeltas)> {
    let scope = generation.scope;
    loop {
        // Within its reach, the observation read every pending delta.
        let complete = !backlog.exceeds(limits, GATED_BACKLOG_BATCHES);
        let deltas = backlog.rows.into_keys().collect::<Vec<_>>();
        let mut drained_through = None;
        let blocked = loop {
            let transaction = db.begin(slatedb::IsolationLevel::SerializableSnapshot)?;
            let claimed =
                super::outbox::load_exact_link(&transaction, scope, operation.operation_id())
                    .await?;
            if !claimed.is_some_and(|(_, claimed, _)| {
                claimed.operation_revision() == operation.operation_revision()
                    && claimed.execution_state() == operation.execution_state()
            }) {
                return Err(HelixDbError::TransactionConflict(
                    "secondary operation claim changed before a gated drain".to_string(),
                ));
            }
            let record = load_operation_index(&transaction, scope, operation).await?;
            let ValidatedDynamicIndexDefinition::Secondary(definition) = record.definition() else {
                return Err(corruption("gated secondary drain loaded another family"));
            };
            let mut accounting = BatchAccounting::new(counters, limits);
            let mut staged_through = drained_through.clone();
            let drain = drain_build_deltas(
                &transaction,
                scope,
                operation,
                definition,
                &mut accounting,
                disposition,
                &deltas,
                &mut staged_through,
            )
            .await?;
            // An empty accounting staged nothing: every remaining key was
            // already reconciled, or its first entity blocks, which the step
            // records durably.
            let staged = !accounting.is_empty();
            if staged {
                counters = accounting.finish()?;
                // Like a progressed step, a drain does not wait for the WAL
                // upload, which would hold the scope's writers for that long:
                // a crash loses it with every later commit, and its deltas
                // stay pending.
                transaction
                    .commit_with_options(
                        &crate::transaction::CommitDurability::Applied.write_options(),
                    )
                    .await?;
                drained_through = staged_through;
            }
            match drain {
                DeltaDrain::Drained => break false,
                DeltaDrain::Blocked(_) => break true,
                // A fresh batch admits at least one delta or blocks on it.
                DeltaDrain::BudgetExhausted if !staged => {
                    return Err(corruption(
                        "a gated secondary drain staged nothing before its budget",
                    ));
                }
                DeltaDrain::BudgetExhausted => {}
            }
        };
        if blocked {
            return Ok((counters, drained_through, GatedDeltas::Blocked(deltas)));
        }
        if complete {
            return Ok((counters, drained_through, GatedDeltas::Every(deltas)));
        }
        backlog = ledgers
            .observe(
                db,
                generation,
                limits,
                delta_ledger::Reach::Batches(GATED_BACKLOG_BATCHES),
            )
            .await?;
    }
}

/// Fails unless every applied-state row left at activation belongs to an
/// entity with a pending delta.
///
/// Validation releases every row whose entity has no delta pending, and
/// keeps the rest for the drains, which delete each with its delta. Only
/// this operation's steps write applied state, and from validation's end on
/// they only release it, while writers only ever delete a row or record a
/// delta, so the rows that pass now are exactly what activation's release
/// drains delete. Runs before activation takes its permit: a scan of a
/// prefix whose rows validation deleted steps over every one of them, which
/// would otherwise stop planning and every writer for that long.
async fn ensure_applied_state_awaits_drains(
    db: &slatedb::Db,
    scope: DataScope,
    operation: &IndexOperationRecord,
) -> Result<()> {
    let prefix = generation_prefix(
        scope,
        RecordKind::AppliedState,
        operation.index_id(),
        operation.generation(),
    );
    let mut rows = db.scan_prefix(&prefix, ..).await?;
    while let Some(row) = rows.next().await? {
        let (entity, value) = decode_applied(scope, &row.key, &row.value)?;
        if value.index_id != operation.index_id() || value.generation != operation.generation() {
            return Err(corruption(
                "secondary applied state escaped its operation generation",
            ));
        }
        let delta = scoped_index_key(
            scope,
            ScopedKey::BuildDelta(IndexEntityStateKey {
                index_id: operation.index_id(),
                generation: operation.generation(),
                entity,
            }),
        );
        if db.get(delta).await?.is_none() {
            return Err(corruption(
                "secondary activation found applied state that validation released",
            ));
        }
    }
    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "one build step needs its storage, transaction, exact operation, definition, stage, batch limits, and scan tuning"
)]
async fn step_build(
    db: &slatedb::Db,
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    operation: &IndexOperationRecord,
    definition: &ValidatedSecondaryIndexDefinition,
    stage: &SecondaryBuildStage,
    limits: SearchIndexBatchLimits,
    scan_tuning: IndexLifecycleScanTuning,
) -> Result<IndexOperationStepResult> {
    match stage {
        SecondaryBuildStage::Scan(progress) => {
            scan_source(
                db,
                transaction,
                scope,
                operation,
                definition,
                progress,
                limits,
                scan_tuning,
            )
            .await
        }
        SecondaryBuildStage::CatchUp(progress) => {
            let deltas = transaction_delta_keys(transaction, scope, operation).await?;
            catch_up(
                transaction,
                scope,
                operation,
                definition,
                progress,
                &deltas,
                None,
                limits,
            )
            .await
        }
        SecondaryBuildStage::Validate(progress) => {
            validate_and_release_applied(
                transaction,
                scope,
                operation,
                definition,
                progress,
                limits,
            )
            .await
        }
        SecondaryBuildStage::Activate(progress) => {
            // Only tests step activation without preparing it; check what the
            // preparation would.
            ensure_applied_state_awaits_drains(db, scope, operation).await?;
            let deltas = transaction_delta_keys(transaction, scope, operation).await?;
            activate(
                transaction,
                scope,
                operation,
                definition,
                progress.counters,
                &deltas,
                None,
                limits,
            )
            .await
        }
    }
}

/// Every pending delta key of the operation's generation, read through
/// `transaction`, for a catch-up or activation step run without
/// preparation, which only tests do.
async fn transaction_delta_keys(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    operation: &IndexOperationRecord,
) -> Result<Vec<Bytes>> {
    let prefix = generation_prefix(
        scope,
        RecordKind::BuildDelta,
        operation.index_id(),
        operation.generation(),
    );
    let mut rows = transaction.scan_prefix(&prefix, ..).await?;
    let mut keys = Vec::new();
    while let Some(row) = rows.next().await? {
        keys.push(row.key);
    }
    Ok(keys)
}

/// Drains the remaining `deltas` after `drained_through` and activates the
/// generation in the same transaction.
///
/// Activation holds the lifecycle permit, which fences writers, and `deltas`
/// are every pending delta key observed under it, so a drain that passes
/// all of them proves the generation equal to its source at commit: drains
/// committed under the same permit reconciled every delta through
/// `drained_through`. A drain one batch cannot finish stays in activation for
/// the next gated step. Validation released every applied row whose entity
/// had no delta pending, which the preparation checked, and a release drain
/// deletes each remaining row with its delta.
#[allow(
    clippy::too_many_arguments,
    reason = "activation binds its transaction, generation, definition, counters, observed deltas, resume key, and budgets"
)]
async fn activate(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    operation: &IndexOperationRecord,
    definition: &ValidatedSecondaryIndexDefinition,
    counters: OperationCounters,
    deltas: &[Bytes],
    mut drained_through: Option<Bytes>,
    limits: SearchIndexBatchLimits,
) -> Result<IndexOperationStepResult> {
    let mut accounting = BatchAccounting::new(counters, limits);
    match drain_build_deltas(
        transaction,
        scope,
        operation,
        definition,
        &mut accounting,
        AppliedStateDisposition::Release,
        deltas,
        &mut drained_through,
    )
    .await?
    {
        DeltaDrain::Drained => {}
        DeltaDrain::BudgetExhausted => {
            return Ok(progressed_build(SecondaryBuildStage::Activate(
                NoCursorProgress {
                    counters: accounting.finish()?,
                },
            )));
        }
        DeltaDrain::Blocked(blocker) => return Ok(IndexOperationStepResult::Blocked(blocker)),
    }
    // Every writer records the deltas it commits (see [`delta_ledger`]), so
    // the keys observed under the permit were all of them. Production trusts
    // that contract rather than rescan the prefix's tombstones while every
    // writer waits: a rescan, and even a seek for the first live key, walks
    // one tombstone per delta the build reconciled (about 2.6 s per million
    // on an in-memory store). Test builds prove it at every activation, so
    // a writer that skips its record fails every lifecycle test that
    // activates.
    #[cfg(any(test, feature = "index-lifecycle-testing"))]
    {
        let left = transaction_delta_keys(transaction, scope, operation).await?;
        assert!(
            left.is_empty(),
            "activation left build deltas no writer recorded: {left:?}"
        );
    }
    Ok(IndexOperationStepResult::Completed(
        IndexOperationOutcome::Build(BuildOperationOutcome::Succeeded),
    ))
}

struct SourceScanCandidate {
    cursor: IndexCursor,
    input_bytes: u64,
    entity: IndexEntity,
    next_value: Option<CanonicalSecondaryValue>,
    applied_key: Bytes,
}

struct ObservedSourceScanCandidate {
    cursor: IndexCursor,
    input_bytes: u64,
    entity: IndexEntity,
    held: HeldValue,
    next_value: Option<CanonicalSecondaryValue>,
}

/// Reconciles one bounded batch of the label's source rows at or below the
/// build's source upper bound.
///
/// The batch is the label's members after the cursor, read with the label
/// bitmap from one snapshot outside the step's serializable transaction (see
/// [`super::label_source`]), so a write inside the scanned range does not
/// abort the step. Every write that commits after the build was created
/// records a delta for its entity (a write whose catalog read predates the
/// creation conflicts with it), and catch-up reconciles that delta from what
/// this step leaves the generation holding (see [`HeldValue`]), so the
/// generation converges whichever snapshot the step read. Rows the build owns
/// (canonical record, applied state, unique entries) stay in the
/// transaction's read set. A blocker is durable, so a step that blocks on a
/// source row first reads that row through the transaction: a write that
/// repairs it before the step commits makes the step retry. A unique entry an
/// earlier batch gave an entity that has since moved off the value is taken
/// over rather than reported as a duplicate (see [`decide_reconciliation`]).
#[allow(
    clippy::too_many_arguments,
    reason = "one source batch needs its storage, transaction, exact operation, definition, progress, limits, and scan tuning"
)]
async fn scan_source(
    db: &slatedb::Db,
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    operation: &IndexOperationRecord,
    definition: &ValidatedSecondaryIndexDefinition,
    progress: &SourceScanProgress,
    limits: SearchIndexBatchLimits,
    scan_tuning: IndexLifecycleScanTuning,
) -> Result<IndexOperationStepResult> {
    let source = db.begin(slatedb::IsolationLevel::Snapshot)?;
    let Some(mut rows) = super::label_source::LabelSource::open(
        &source,
        scope,
        definition.element_kind(),
        definition.label().as_str(),
        progress,
        limits,
        scan_tuning,
    )
    .await?
    else {
        return Ok(progressed_build(SecondaryBuildStage::CatchUp(
            PrefixScanProgress {
                cursor: None,
                counters: progress.counters,
            },
        )));
    };
    let mut candidates = Vec::with_capacity(limits.max_entities().get());
    let mut candidate_input_bytes = 0_u64;
    // Where the scan resumes once every candidate is reconciled: `None`
    // once the label has no member left.
    let mut resume = None;
    let mut scratch = view::Scratch::new();
    loop {
        let row = match rows.next().await? {
            super::label_source::LabelRead::Row(row) => row,
            super::label_source::LabelRead::Exhausted => break,
            super::label_source::LabelRead::Paused(cursor) => {
                resume = Some(cursor);
                break;
            }
        };
        let input_bytes = row.key.len().saturating_add(row.value.len()) as u64;
        let complete_cursor = IndexCursor::try_new(row.key.clone()).map_err(operation_error)?;
        if candidate_input_bytes.saturating_add(input_bytes) > limits.max_input_bytes().get() {
            if candidates.is_empty() {
                transaction.get(&row.key).await?;
                return Ok(IndexOperationStepResult::Blocked(
                    IndexOperationBlocker::OversizedEntity {
                        entity_kind: definition.element_kind(),
                        entity_id: row.entity_id,
                        observed: input_bytes,
                        limit: limits.max_input_bytes().get(),
                    },
                ));
            }
            resume = Some(
                candidates
                    .last()
                    .map(|candidate: &SourceScanCandidate| candidate.cursor.clone())
                    .expect("a batch stopped by its input bytes holds a candidate"),
            );
            break;
        }
        let entity_id = row.entity_id;
        let properties = match decode_indexed_source(definition, &row.value, &mut scratch) {
            Ok(properties) => properties,
            Err(_) => {
                transaction.get(&row.key).await?;
                return Ok(IndexOperationStepResult::Blocked(
                    IndexOperationBlocker::InvalidSourceData {
                        entity_kind: definition.element_kind(),
                        entity_id,
                    },
                ));
            }
        };
        let value = match storable_value(
            scope,
            operation.index_id(),
            operation.generation(),
            definition,
            &properties,
            entity_id,
        ) {
            Ok(value) => value,
            Err(_) => {
                transaction.get(&row.key).await?;
                return Ok(IndexOperationStepResult::Blocked(
                    IndexOperationBlocker::InvalidSourceData {
                        entity_kind: definition.element_kind(),
                        entity_id,
                    },
                ));
            }
        };
        let entity = IndexEntity {
            kind: definition.element_kind(),
            id: entity_id,
        };
        let applied_key = scoped_index_key(
            scope,
            ScopedKey::AppliedState(IndexEntityStateKey {
                index_id: operation.index_id(),
                generation: operation.generation(),
                entity,
            }),
        );
        candidates.push(SourceScanCandidate {
            cursor: complete_cursor,
            input_bytes,
            entity,
            next_value: value,
            applied_key,
        });
        candidate_input_bytes = candidate_input_bytes.saturating_add(input_bytes);
    }

    let applied_keys = candidates
        .iter()
        .map(|candidate| candidate.applied_key.clone())
        .collect::<Vec<_>>();
    let applied_values = if applied_keys.is_empty() {
        Vec::new()
    } else {
        transaction.multi_get(&applied_keys).await?
    };
    let mut applied_values = applied_values.into_iter();
    let mut observed = Vec::with_capacity(candidates.len());
    let mut unique_keys = Vec::new();
    for candidate in candidates {
        let applied_value = applied_values
            .next()
            .expect("each secondary source entity has one applied-state observation");
        // The scan reaches each entity once: without an applied row the
        // generation holds nothing for it yet.
        let held = match decode_previous_applied(
            scope,
            operation.index_id(),
            operation.generation(),
            candidate.entity,
            &candidate.applied_key,
            applied_value.as_deref(),
        )? {
            Some(value) => HeldValue::Applied(value),
            None => HeldValue::Unconfirmed(None),
        };
        if definition.unique() {
            unique_keys.extend(unique_observation_keys(
                scope,
                operation.index_id(),
                operation.generation(),
                definition,
                candidate.entity.id,
                held.candidate(),
                candidate.next_value.as_ref(),
            )?);
        }
        observed.push(ObservedSourceScanCandidate {
            cursor: candidate.cursor,
            input_bytes: candidate.input_bytes,
            entity: candidate.entity,
            held,
            next_value: candidate.next_value,
        });
    }
    assert!(applied_values.next().is_none());

    unique_keys.sort_unstable();
    unique_keys.dedup();
    let unique_values = if unique_keys.is_empty() {
        Vec::new()
    } else {
        transaction.multi_get(&unique_keys).await?
    };
    let mut unique_entries = unique_keys
        .into_iter()
        .zip(unique_values.into_iter().map(UniqueEntry::Observed))
        .collect::<BTreeMap<_, _>>();
    let mut accounting = BatchAccounting::new(progress.counters, limits);
    let mut cursor = progress.cursor.clone();
    for candidate in observed {
        let entity = candidate.entity;
        let plan = match decide_reconciliation(
            transaction,
            scope,
            IndexEntityStateKey {
                index_id: operation.index_id(),
                generation: operation.generation(),
                entity,
            },
            definition,
            &candidate.held,
            candidate.next_value.as_ref(),
            &mut unique_entries,
            AppliedStateDisposition::Retain,
        )
        .await?
        {
            EntityReconciliation::Writes { plan, .. } => plan,
            EntityReconciliation::Blocked(blocker) => {
                transaction.get(candidate.cursor.as_bytes()).await?;
                // The duplicate's owner joins the read set too, so a write
                // that moves either entity before this step commits makes it
                // retry.
                let IndexOperationBlocker::UniquenessViolation {
                    first_entity_id, ..
                } = blocker
                else {
                    return Ok(IndexOperationStepResult::Blocked(blocker));
                };
                transaction
                    .get(authoritative_property_key(
                        scope,
                        IndexEntity {
                            kind: entity.kind,
                            id: first_entity_id,
                        },
                    ))
                    .await?;
                return Ok(IndexOperationStepResult::Blocked(blocker));
            }
        };
        if !accounting.can_admit_output(&plan) {
            if accounting.is_empty() {
                transaction.get(candidate.cursor.as_bytes()).await?;
                return Ok(IndexOperationStepResult::Blocked(
                    IndexOperationBlocker::OversizedEntity {
                        entity_kind: entity.kind,
                        entity_id: entity.id,
                        observed: plan.output_bytes,
                        limit: limits.max_output_bytes().get(),
                    },
                ));
            }
            resume = Some(
                cursor
                    .clone()
                    .expect("a batch with an admitted entity has its cursor"),
            );
            break;
        }
        plan.stage(transaction)?;
        for write in &plan.writes {
            match write {
                EntityWrite::Put { key, value } if unique_entries.contains_key(key) => {
                    unique_entries.insert(key.clone(), UniqueEntry::Staged(Some(value.clone())));
                }
                EntityWrite::Delete(key) if unique_entries.contains_key(key) => {
                    unique_entries.insert(key.clone(), UniqueEntry::Staged(None));
                }
                EntityWrite::Put { .. } | EntityWrite::Delete(_) | EntityWrite::Bitmap { .. } => {}
            }
        }
        accounting.admit_scan(candidate.input_bytes, Some(&plan))?;
        cursor = Some(candidate.cursor);
    }
    let counters = accounting.finish()?;
    let next = match resume {
        None => SecondaryBuildStage::CatchUp(PrefixScanProgress {
            cursor: None,
            counters,
        }),
        Some(cursor) => SecondaryBuildStage::Scan(SourceScanProgress {
            inclusive_upper_bound: progress.inclusive_upper_bound.clone(),
            cursor: Some(cursor),
            counters,
        }),
    };
    Ok(progressed_build(next))
}

/// Drains the delta prefix after `drained_through` inside a gated step
/// transaction.
///
/// The caller fences the scope's writers, `deltas` are every pending delta
/// key observed under that fence, and drains committed under it reconciled
/// every delta through `drained_through`, so a drain that passes every key
/// proves the prefix empty at commit and the build moves on to validation,
/// while a drain a budget stops stays in catch-up. Every applied value is
/// retained for validation to check.
#[allow(
    clippy::too_many_arguments,
    reason = "catch-up binds its transaction, generation, definition, progress, observed deltas, resume key, and budgets"
)]
async fn catch_up(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    operation: &IndexOperationRecord,
    definition: &ValidatedSecondaryIndexDefinition,
    progress: &PrefixScanProgress,
    deltas: &[Bytes],
    mut drained_through: Option<Bytes>,
    limits: SearchIndexBatchLimits,
) -> Result<IndexOperationStepResult> {
    let mut accounting = BatchAccounting::new(progress.counters, limits);
    let drain = drain_build_deltas(
        transaction,
        scope,
        operation,
        definition,
        &mut accounting,
        AppliedStateDisposition::Retain,
        deltas,
        &mut drained_through,
    )
    .await?;
    let progress = PrefixScanProgress {
        cursor: None,
        counters: accounting.finish()?,
    };
    Ok(match drain {
        DeltaDrain::Drained => progressed_build(SecondaryBuildStage::Validate(progress)),
        DeltaDrain::BudgetExhausted => progressed_build(SecondaryBuildStage::CatchUp(progress)),
        DeltaDrain::Blocked(blocker) => IndexOperationStepResult::Blocked(blocker),
    })
}

/// What one delta reconciliation leaves in an entity's applied-state row.
#[derive(Debug, Clone, Copy)]
enum AppliedStateDisposition {
    /// Record the reconciled value: it is the value the generation holds for
    /// the entity, which a later delta or validation compares against.
    Retain,
    /// Delete the row. Legal only while the same transaction deletes the
    /// entity's delta: the generation then holds exactly the source value,
    /// so the next delta a writer records carries that value as its
    /// before-image (see [`HeldValue`]). A writer racing the transaction
    /// conflicts on the delta or source key it reads.
    Release,
}

/// What an entity's lifecycle rows prove its generation holds.
///
/// Scan and catch-up write an applied-state row with every entry they give
/// an entity and delete it with the entity's last entry, so until validation
/// releases the entity, or a writer to a unique generation moves it, its row
/// mirrors the generation exactly. Such a writer (see
/// [`release_while_building`] and [`claim_while_building`]) releases every
/// entry the entity holds, deletes the row, claims the new value, and records
/// that value as the delta's before-image, so the generation then holds
/// exactly the before-image. Validation releases a row only while a point
/// read its commit conflicts on proves no delta pending, and the drains
/// release the rest together with their deltas. The generation then holds
/// the source value, which the next delta records as its before-image. A
/// missing row therefore means the generation holds that before-image or
/// nothing, and the rows alone cannot tell which: a delta recorded before
/// the scan reached the entity carries a value the generation never held.
#[derive(Debug, Clone, PartialEq, Eq)]
enum HeldValue {
    /// The applied-state row: the generation holds exactly this value.
    Applied(CanonicalSecondaryValue),
    /// No applied-state row: the generation holds this value or nothing.
    /// Reconciliation removes it only where an entry provably names the
    /// entity, and writes the next value even when it is equal. `None`
    /// proves the generation holds nothing.
    Unconfirmed(Option<CanonicalSecondaryValue>),
}

impl HeldValue {
    /// The value the generation may hold for the entity.
    fn candidate(&self) -> Option<&CanonicalSecondaryValue> {
        match self {
            Self::Applied(value) => Some(value),
            Self::Unconfirmed(value) => value.as_ref(),
        }
    }
}

/// Closed result of reconciling pending deltas inside one transaction.
#[derive(Debug)]
enum DeltaDrain {
    /// The drain passed every pending delta key.
    Drained,
    /// A batch budget stopped the drain before the last key.
    BudgetExhausted,
    /// One entity cannot be reconciled until an operator intervenes.
    Blocked(IndexOperationBlocker),
}

/// Reconciles and deletes the pending `deltas` after `staged_through` until
/// none is left or a budget of `accounting` is reached, advancing
/// `staged_through` to each delta it stages.
///
/// `deltas` are sorted delta keys of the operation's generation, read by key
/// through the transaction; a key whose delta is gone was reconciled since
/// it was observed and is skipped. Only a caller that fences writers may
/// start after a key: deltas before it must be reconciled by transactions
/// that committed under that fence.
///
/// Each delta reconciles the generation from what the entity's lifecycle
/// rows prove it holds (see [`HeldValue`]) to the current source value. A
/// transaction read sees only the writes staged before it opened, so a
/// transaction opened after this drain observes its deletes.
///
/// A `Blocked` result leaves the reconciliations staged before the blocked
/// entity for the caller to commit. Each of them left its entity reconciled
/// with no pending delta, so a retry from the unchanged checkpoint drains
/// only what remains.
#[allow(
    clippy::too_many_arguments,
    reason = "a drain binds its transaction, generation, definition, budgets, disposition, observed deltas, and resume key"
)]
async fn drain_build_deltas(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    operation: &IndexOperationRecord,
    definition: &ValidatedSecondaryIndexDefinition,
    accounting: &mut BatchAccounting,
    disposition: AppliedStateDisposition,
    deltas: &[Bytes],
    staged_through: &mut Option<Bytes>,
) -> Result<DeltaDrain> {
    let resume = staged_through
        .as_ref()
        .map_or(0, |through| deltas.partition_point(|key| key <= through));
    for chunk in deltas[resume..].chunks(accounting.limits.max_entities().get()) {
        let values = transaction.multi_get(chunk).await?;
        for (key, value) in chunk.iter().zip(values) {
            let Some(value) = value else {
                continue;
            };
            if !accounting.can_read_another() {
                return Ok(DeltaDrain::BudgetExhausted);
            }
            let input_bytes = key.len().saturating_add(value.len()) as u64;
            let (entity, value) = decode_delta(scope, key, &value)?;
            if value.index_id != operation.index_id()
                || value.generation != operation.generation()
                || entity.kind != definition.element_kind()
            {
                return Err(corruption("secondary delta ownership mismatch"));
            }
            if !accounting.can_admit_input(input_bytes) {
                if accounting.is_empty() {
                    return Ok(DeltaDrain::Blocked(
                        IndexOperationBlocker::OversizedEntity {
                            entity_kind: entity.kind,
                            entity_id: entity.id,
                            observed: input_bytes,
                            limit: accounting.limits.max_input_bytes().get(),
                        },
                    ));
                }
                return Ok(DeltaDrain::BudgetExhausted);
            }
            let properties =
                read_authoritative_properties(transaction, scope, definition, entity).await?;
            let next_value = match properties {
                Some(properties) => match storable_value(
                    scope,
                    operation.index_id(),
                    operation.generation(),
                    definition,
                    &properties,
                    entity.id,
                ) {
                    Ok(value) => value,
                    Err(_) => {
                        return Ok(DeltaDrain::Blocked(
                            IndexOperationBlocker::InvalidSourceData {
                                entity_kind: entity.kind,
                                entity_id: entity.id,
                            },
                        ));
                    }
                },
                None => None,
            };
            let mut plan = match reconciliation_plan(
                transaction,
                scope,
                IndexEntityStateKey {
                    index_id: operation.index_id(),
                    generation: operation.generation(),
                    entity,
                },
                definition,
                &value.state,
                next_value.as_ref(),
                disposition,
            )
            .await?
            {
                EntityReconciliation::Writes { plan, .. } => plan,
                EntityReconciliation::Blocked(blocker) => {
                    return Ok(DeltaDrain::Blocked(blocker));
                }
            };
            plan.delete(key.clone());
            if !accounting.can_admit_output(&plan) {
                if accounting.is_empty() {
                    return Ok(DeltaDrain::Blocked(
                        IndexOperationBlocker::OversizedEntity {
                            entity_kind: entity.kind,
                            entity_id: entity.id,
                            observed: plan.output_bytes,
                            limit: accounting.limits.max_output_bytes().get(),
                        },
                    ));
                }
                return Ok(DeltaDrain::BudgetExhausted);
            }
            plan.stage(transaction)?;
            accounting.admit_scan(input_bytes, Some(&plan))?;
            *staged_through = Some(key.clone());
        }
    }
    Ok(DeltaDrain::Drained)
}

struct ExactCatchUpRow {
    delta_key: Bytes,
    entity: IndexEntity,
    input_bytes: u64,
    held: HeldValue,
    delta_state: CoalescedBuildDeltaState,
    next_value: Option<CanonicalSecondaryValue>,
    unique_entry_keys: Vec<Bytes>,
}

/// Reconciles one prepared batch of a backlog beyond its stage's reach.
///
/// The step stays in its stage: the next preparation reconciles the rest the
/// same way, or takes the stage's gate once the remainder is within reach
/// ([`GATED_BACKLOG_BATCHES`], or [`ACTIVATION_BACKLOG_BATCHES`] for
/// activation).
#[allow(
    clippy::too_many_arguments,
    reason = "an exact drain binds its transaction, generation, definition, counters, stage, budgets, and prepared keys"
)]
async fn catch_up_exact(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    operation: &IndexOperationRecord,
    definition: &ValidatedSecondaryIndexDefinition,
    counters: OperationCounters,
    drain: ExactDrain<'_>,
    limits: SearchIndexBatchLimits,
    prepared_keys: &[IndexEntityStateKey],
) -> Result<IndexOperationStepResult> {
    assert!(
        !prepared_keys.is_empty(),
        "an exact catch-up batch contains at least one durable delta key"
    );
    let delta_keys = prepared_keys
        .iter()
        .map(|key| scoped_index_key(scope, ScopedKey::BuildDelta(*key)))
        .collect::<Vec<_>>();
    let delta_values = transaction.multi_get(&delta_keys).await?;
    let mut decoded = Vec::with_capacity(prepared_keys.len());
    for ((prepared_key, delta_key), delta_value) in
        prepared_keys.iter().zip(delta_keys).zip(delta_values)
    {
        let Some(delta_value) = delta_value else {
            continue;
        };
        let (entity, value) = decode_delta(scope, &delta_key, &delta_value)?;
        if *prepared_key
            != (IndexEntityStateKey {
                index_id: value.index_id,
                generation: value.generation,
                entity,
            })
            || value.index_id != operation.index_id()
            || value.generation != operation.generation()
            || entity.kind != definition.element_kind()
        {
            return Err(corruption("secondary exact delta ownership mismatch"));
        }
        decoded.push((
            delta_key,
            entity,
            u64::try_from(delta_value.len()).unwrap_or(u64::MAX),
            value.state,
        ));
    }

    let property_keys = decoded
        .iter()
        .map(|(_, entity, _, _)| authoritative_property_key(scope, *entity))
        .collect::<Vec<_>>();
    let property_values = transaction.multi_get(&property_keys).await?;
    let applied_keys = decoded
        .iter()
        .map(|(_, entity, _, _)| {
            scoped_index_key(
                scope,
                ScopedKey::AppliedState(IndexEntityStateKey {
                    index_id: operation.index_id(),
                    generation: operation.generation(),
                    entity: *entity,
                }),
            )
        })
        .collect::<Vec<_>>();
    let applied_values = transaction.multi_get(&applied_keys).await?;
    let mut rows = Vec::with_capacity(decoded.len());
    let mut unique_keys = Vec::new();
    let mut scratch = view::Scratch::new();
    for (
        (((delta_key, entity, delta_value_bytes, delta_state), property_key), property_value),
        applied_pair,
    ) in decoded
        .into_iter()
        .zip(property_keys)
        .zip(property_values)
        .zip(applied_keys.into_iter().zip(applied_values))
    {
        let next_value = match property_value.as_ref() {
            Some(properties) => {
                let properties = decode_indexed_source(definition, properties, &mut scratch)?;
                match storable_value(
                    scope,
                    operation.index_id(),
                    operation.generation(),
                    definition,
                    &properties,
                    entity.id,
                ) {
                    Ok(value) => value,
                    Err(_) => {
                        return Ok(IndexOperationStepResult::Blocked(
                            IndexOperationBlocker::InvalidSourceData {
                                entity_kind: entity.kind,
                                entity_id: entity.id,
                            },
                        ));
                    }
                }
            }
            None => None,
        };
        let (applied_key, applied_value) = applied_pair;
        let state_key = IndexEntityStateKey {
            index_id: operation.index_id(),
            generation: operation.generation(),
            entity,
        };
        let held = held_value(
            scope,
            state_key,
            &applied_key,
            applied_value.as_deref(),
            &delta_state,
        )?;
        let unique_entry_keys = if definition.unique() {
            // A claim released earlier in this batch leaves the entity
            // holding at most its before-image, so observe that entry too.
            let before = match &delta_state {
                CoalescedBuildDeltaState::SecondaryBefore(before) => before.as_ref(),
                CoalescedBuildDeltaState::Marker | CoalescedBuildDeltaState::VectorBefore(_) => {
                    None
                }
            };
            let mut keys = unique_observation_keys(
                scope,
                operation.index_id(),
                operation.generation(),
                definition,
                entity.id,
                held.candidate().into_iter().chain(before),
                next_value.as_ref(),
            )?;
            keys.sort_unstable();
            keys.dedup();
            unique_keys.extend(keys.iter().cloned());
            keys
        } else {
            Vec::new()
        };
        let input_bytes = u64::try_from(
            delta_key
                .len()
                .saturating_add(usize::try_from(delta_value_bytes).unwrap_or(usize::MAX))
                .saturating_add(property_key.len())
                .saturating_add(property_value.as_ref().map_or(0, Bytes::len))
                .saturating_add(applied_key.len())
                .saturating_add(applied_value.as_ref().map_or(0, Bytes::len)),
        )
        .unwrap_or(u64::MAX);
        rows.push(ExactCatchUpRow {
            delta_key,
            entity,
            input_bytes,
            held,
            delta_state,
            next_value,
            unique_entry_keys,
        });
    }

    unique_keys.sort_unstable();
    unique_keys.dedup();
    let unique_values = transaction.multi_get(&unique_keys).await?;
    let mut unique_entries = unique_keys
        .into_iter()
        .zip(unique_values.into_iter().map(UniqueEntry::Observed))
        .collect::<BTreeMap<_, _>>();
    let mut accounting = BatchAccounting::new(counters, limits);
    // Owners whose stale unique claim an earlier entity of this batch took.
    let mut released = BTreeSet::new();
    for row in rows {
        let unique_input_bytes = row
            .unique_entry_keys
            .iter()
            .map(|key| {
                key.len().saturating_add(
                    unique_entries
                        .get(key)
                        .and_then(UniqueEntry::value)
                        .map_or(0, Bytes::len),
                )
            })
            .fold(0_usize, usize::saturating_add);
        let input_bytes = row
            .input_bytes
            .saturating_add(u64::try_from(unique_input_bytes).unwrap_or(u64::MAX));
        let state_key = IndexEntityStateKey {
            index_id: operation.index_id(),
            generation: operation.generation(),
            entity: row.entity,
        };
        let held = if released.contains(&row.entity.id) {
            held_value(scope, state_key, &[], None, &row.delta_state)?
        } else {
            row.held
        };
        let (mut plan, released_owner) = match decide_reconciliation(
            transaction,
            scope,
            state_key,
            definition,
            &held,
            row.next_value.as_ref(),
            &mut unique_entries,
            drain.disposition(),
        )
        .await?
        {
            EntityReconciliation::Writes {
                plan,
                released_owner,
            } => (plan, released_owner),
            EntityReconciliation::Blocked(blocker) => {
                return Ok(IndexOperationStepResult::Blocked(blocker));
            }
        };
        plan.delete(row.delta_key);
        if !accounting.can_admit_input(input_bytes) || !accounting.can_admit_output(&plan) {
            if accounting.is_empty() {
                return Ok(IndexOperationStepResult::Blocked(
                    IndexOperationBlocker::OversizedEntity {
                        entity_kind: row.entity.kind,
                        entity_id: row.entity.id,
                        observed: input_bytes.max(plan.output_bytes),
                        limit: limits
                            .max_input_bytes()
                            .get()
                            .min(limits.max_output_bytes().get()),
                    },
                ));
            }
            break;
        }
        plan.stage(transaction)?;
        for write in &plan.writes {
            match write {
                EntityWrite::Put { key, value } if unique_entries.contains_key(key) => {
                    unique_entries.insert(key.clone(), UniqueEntry::Staged(Some(value.clone())));
                }
                EntityWrite::Delete(key) if unique_entries.contains_key(key) => {
                    unique_entries.insert(key.clone(), UniqueEntry::Staged(None));
                }
                EntityWrite::Put { .. } | EntityWrite::Delete(_) | EntityWrite::Bitmap { .. } => {}
            }
        }
        released.extend(released_owner);
        accounting.admit_scan(input_bytes, Some(&plan))?;
    }
    Ok(progressed_build(drain.stage(accounting.finish()?)))
}

/// The stage an exact-key drain runs in, which fixes what it leaves in
/// applied-state rows and where the build stays.
#[derive(Debug, Clone, Copy)]
enum ExactDrain<'a> {
    /// Catch-up retains each reconciled value for validation to check.
    CatchUp,
    /// Validation releases each row with its delta and keeps its cursor: a
    /// release drain writes no applied row the cursor could have passed.
    Validation(Option<&'a IndexCursor>),
    /// Activation releases each row with its delta, as its gated drain does,
    /// and stays in activation.
    Activation,
}

impl ExactDrain<'_> {
    const fn disposition(self) -> AppliedStateDisposition {
        match self {
            Self::CatchUp => AppliedStateDisposition::Retain,
            Self::Validation(_) | Self::Activation => AppliedStateDisposition::Release,
        }
    }

    fn stage(self, counters: OperationCounters) -> SecondaryBuildStage {
        match self {
            Self::CatchUp => SecondaryBuildStage::CatchUp(PrefixScanProgress {
                cursor: None,
                counters,
            }),
            Self::Validation(cursor) => SecondaryBuildStage::Validate(PrefixScanProgress {
                cursor: cursor.cloned(),
                counters,
            }),
            Self::Activation => SecondaryBuildStage::Activate(NoCursorProgress { counters }),
        }
    }
}

/// Rows of a unique validation batch whose authoritative rows and entries
/// are read in one call each.
///
/// Small enough that one group's source rows stay far below the batch's input
/// budget, large enough that a batch takes few round trips.
const UNIQUE_VALIDATION_READ_GROUP: usize = 32;

/// One validation batch's applied-state keys, observed outside any
/// transaction, and whether more rows follow them.
///
/// Only this operation's build steps create applied-state rows, and they run
/// one at a time, so no row can appear among or between the observed keys
/// before the batch's transaction reads them; a writer may only delete one.
#[derive(Debug)]
pub(crate) struct ObservedValidationBatch {
    keys: Vec<Bytes>,
    more: bool,
}

/// Observes the next validation batch's applied-state keys after `cursor`.
async fn observe_validation_batch(
    db: &slatedb::Db,
    scope: DataScope,
    operation: &IndexOperationRecord,
    cursor: Option<&IndexCursor>,
    limits: SearchIndexBatchLimits,
) -> Result<ObservedValidationBatch> {
    let prefix = generation_prefix(
        scope,
        RecordKind::AppliedState,
        operation.index_id(),
        operation.generation(),
    );
    let start = cursor_suffix(&prefix, cursor)?.map_or(Bound::Unbounded, Bound::Excluded);
    let mut rows = db
        .scan_prefix(&prefix, (start, Bound::<Bytes>::Unbounded))
        .await?;
    let batch_entities = limits.max_entities().get();
    let mut keys = Vec::with_capacity(batch_entities);
    while keys.len() < batch_entities {
        let Some(row) = rows.next().await? else {
            return Ok(ObservedValidationBatch { keys, more: false });
        };
        keys.push(row.key);
    }
    let more = rows.next().await?.is_some();
    Ok(ObservedValidationBatch { keys, more })
}

/// Releases one observed validation batch, reading its rows by key.
///
/// Point reads keep the batch's conflicts to writes on its own entities: a
/// range read through the transaction would conflict with a write to any
/// entity the validation has not reached yet. A row a writer deleted since it
/// was observed is skipped; that entity's delta reconciles it.
#[allow(
    clippy::too_many_arguments,
    reason = "a validation batch binds its transaction, generation, definition, cursor, counters, budgets, and observed keys"
)]
async fn validate_observed_batch(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    operation: &IndexOperationRecord,
    definition: &ValidatedSecondaryIndexDefinition,
    cursor: Option<IndexCursor>,
    counters: OperationCounters,
    limits: SearchIndexBatchLimits,
    batch: &ObservedValidationBatch,
) -> Result<IndexOperationStepResult> {
    let values = transaction.multi_get(&batch.keys).await?;
    let rows = batch
        .keys
        .iter()
        .zip(values)
        .filter_map(|(key, value)| value.map(|value| (key.clone(), value)))
        .collect();
    release_validated_rows(
        transaction,
        scope,
        operation,
        definition,
        cursor,
        counters,
        limits,
        rows,
        batch.more,
    )
    .await
}

/// Releases one batch of applied-state rows read through the transaction.
///
/// This is the direct step's path; prepared validation observes its keys
/// first (see [`validate_observed_batch`]).
async fn validate_and_release_applied(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    operation: &IndexOperationRecord,
    definition: &ValidatedSecondaryIndexDefinition,
    progress: &PrefixScanProgress,
    limits: SearchIndexBatchLimits,
) -> Result<IndexOperationStepResult> {
    let prefix = generation_prefix(
        scope,
        RecordKind::AppliedState,
        operation.index_id(),
        operation.generation(),
    );
    let start =
        cursor_suffix(&prefix, progress.cursor.as_ref())?.map_or(Bound::Unbounded, Bound::Excluded);
    let mut scanned = transaction
        .scan_prefix(&prefix, (start, Bound::<Bytes>::Unbounded))
        .await?;
    let batch_entities = limits.max_entities().get();
    let mut rows = Vec::with_capacity(batch_entities);
    while rows.len() < batch_entities {
        let Some(row) = scanned.next().await? else {
            break;
        };
        rows.push((row.key, row.value));
    }
    let more = rows.len() == batch_entities && scanned.next().await?.is_some();
    release_validated_rows(
        transaction,
        scope,
        operation,
        definition,
        progress.cursor.clone(),
        progress.counters,
        limits,
        rows,
        more,
    )
    .await
}

/// Releases one batch of validated applied-state rows while writes continue.
///
/// A row may be released only while its entity has no pending delta: the row
/// is then the only proof of what the generation holds (see [`HeldValue`]).
/// Each entity's delta is point-read through the transaction. An entity with
/// a delta pending keeps its row: a later validation or activation drain
/// reconciles that delta with the Release disposition, which deletes the row
/// with it, so the cursor may pass it. A write that records a delta for, or
/// changes the source of, an entity the batch releases conflicts with the
/// batch's read of that delta, applied-state row or source row, so the batch
/// retries rather than release a row the new delta depends on.
#[allow(
    clippy::too_many_arguments,
    reason = "releasing a batch binds its transaction, generation, definition, cursor, counters, budgets, rows, and continuation"
)]
async fn release_validated_rows(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    operation: &IndexOperationRecord,
    definition: &ValidatedSecondaryIndexDefinition,
    cursor: Option<IndexCursor>,
    counters: OperationCounters,
    limits: SearchIndexBatchLimits,
    rows: Vec<(Bytes, Bytes)>,
    more: bool,
) -> Result<IndexOperationStepResult> {
    let mut accounting = BatchAccounting::new(counters, limits);
    let mut candidates = Vec::with_capacity(rows.len());
    for (key, value) in rows {
        let (entity, applied) = decode_applied(scope, &key, &value)?;
        let AppliedFamilyState::Secondary(Some(applied_value)) = applied.state else {
            return Err(corruption(
                "secondary validation found non-secondary or empty applied state",
            ));
        };
        if applied.index_id != operation.index_id()
            || applied.generation != operation.generation()
            || entity.kind != definition.element_kind()
        {
            return Err(corruption("secondary applied-state ownership mismatch"));
        }
        candidates.push(((key, value), entity, applied_value));
    }
    let mut exhausted = !more;
    let delta_keys = candidates
        .iter()
        .map(|(_, entity, _)| {
            scoped_index_key(
                scope,
                ScopedKey::BuildDelta(IndexEntityStateKey {
                    index_id: operation.index_id(),
                    generation: operation.generation(),
                    entity: *entity,
                }),
            )
        })
        .collect::<Vec<_>>();
    let pending_deltas = transaction.multi_get(&delta_keys).await?;
    // A unique row is released only once its authoritative row and entry
    // agree with it. They are read a group at a time: few round trips keep
    // the batch's transaction, and so its conflicts, short, while each
    // group's source rows count against the batch's input budget before the
    // next group is read.
    let mut scratch = view::Scratch::new();
    let mut cursor = cursor;
    let mut rows = candidates.into_iter().zip(pending_deltas).peekable();
    'groups: while rows.peek().is_some() {
        let group = rows
            .by_ref()
            .take(UNIQUE_VALIDATION_READ_GROUP)
            .collect::<Vec<_>>();
        let (authoritative_rows, entries) = if definition.unique() {
            let property_keys = group
                .iter()
                .map(|((_, entity, _), _)| authoritative_property_key(scope, *entity))
                .collect::<Vec<_>>();
            let entry_keys = group
                .iter()
                .map(|((_, entity, value), _)| {
                    secondary_entry_key(
                        scope,
                        operation.index_id(),
                        operation.generation(),
                        definition,
                        value.clone(),
                        entity.id,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            (
                transaction.multi_get(&property_keys).await?,
                transaction.multi_get(&entry_keys).await?,
            )
        } else {
            (Vec::new(), Vec::new())
        };
        for (index, (((key, row_value), entity, value), pending_delta)) in
            group.into_iter().enumerate()
        {
            if !accounting.can_read_another() {
                exhausted = false;
                break 'groups;
            }
            let source_bytes = authoritative_rows
                .get(index)
                .and_then(Option::as_ref)
                .map_or(0, Bytes::len);
            let input_bytes = key
                .len()
                .saturating_add(row_value.len())
                .saturating_add(source_bytes) as u64;
            let mut plan = EntityWritePlan::default();
            if pending_delta.is_none() {
                if definition.unique() {
                    let properties = authoritative_rows[index]
                        .as_ref()
                        .map(|bytes| decode_indexed_source(definition, bytes, &mut scratch))
                        .transpose()?
                        .ok_or_else(|| {
                            corruption("unique secondary owner source row disappeared")
                        })?;
                    let authoritative = canonical_value(definition, &properties, entity.id)
                        .map_err(|_| corruption("unique secondary owner source is unsupported"))?;
                    if authoritative.as_ref() != Some(&value) {
                        return Err(corruption(
                            "unique secondary applied state differs from authoritative source",
                        ));
                    }
                    let Some(entry) = entries[index].as_ref() else {
                        return Err(corruption("unique secondary applied state has no entry"));
                    };
                    let owner = decode_secondary_entry_value(
                        operation.index_id(),
                        operation.generation(),
                        definition_lane(definition),
                        entry,
                    )?;
                    if owner != entity.id {
                        return Ok(IndexOperationStepResult::Blocked(
                            IndexOperationBlocker::UniquenessViolation {
                                first_entity_id: owner,
                                second_entity_id: entity.id,
                            },
                        ));
                    }
                }
                plan.delete(key.clone());
            }
            if !accounting.can_admit_input(input_bytes) || !accounting.can_admit_output(&plan) {
                if accounting.is_empty() {
                    return Ok(IndexOperationStepResult::Blocked(
                        IndexOperationBlocker::OversizedEntity {
                            entity_kind: entity.kind,
                            entity_id: entity.id,
                            observed: input_bytes.max(plan.output_bytes),
                            limit: limits
                                .max_input_bytes()
                                .get()
                                .min(limits.max_output_bytes().get()),
                        },
                    ));
                }
                exhausted = false;
                break 'groups;
            }
            plan.stage(transaction)?;
            accounting.admit_scan(input_bytes, Some(&plan))?;
            cursor = Some(IndexCursor::try_new(key).map_err(operation_error)?);
        }
    }
    // Validation revisits entities the scan and catch-up already counted:
    // its rows bound the batch and add bytes and operations, never entities.
    let counters = OperationCounters {
        entities: counters.entities,
        ..accounting.finish()?
    };
    let next = if exhausted {
        SecondaryBuildStage::Activate(NoCursorProgress { counters })
    } else {
        SecondaryBuildStage::Validate(PrefixScanProgress { cursor, counters })
    };
    Ok(progressed_build(next))
}

async fn step_cleanup(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    operation: &IndexOperationRecord,
    definition: &ValidatedSecondaryIndexDefinition,
    progress: &SecondaryCleanupProgress,
    aborting: bool,
    limits: SearchIndexBatchLimits,
) -> Result<IndexOperationStepResult> {
    let next = match progress {
        // Every secondary row is keyed by generation, so on a store that
        // admits dropped-generation entries a drop or abort deletes nothing
        // more: the entry `Finalize` leaves covers every row, whether this
        // cleanup has yet to start or had deleted some of them one by one
        // before the store was admitted.
        SecondaryCleanupProgress::DeleteEntries(PrefixScanProgress { counters, .. })
        | SecondaryCleanupProgress::DeleteDeltas(PrefixScanProgress { counters, .. })
            if dropped::admitted(transaction).await? =>
        {
            SecondaryCleanupProgress::Finalize(NoCursorProgress {
                counters: *counters,
            })
        }
        SecondaryCleanupProgress::DeleteEntries(progress) => {
            let cleanup = delete_generation_rows(
                transaction,
                scope,
                operation.index_id(),
                operation.generation(),
                progress,
                definition.element_kind(),
                limits,
            )
            .await?;
            let (cursor, counters, exhausted) = match cleanup {
                CleanupBatch::Progress {
                    cursor,
                    counters,
                    exhausted,
                } => (cursor, counters, exhausted),
                CleanupBatch::Blocked(blocker) => {
                    return Ok(IndexOperationStepResult::Blocked(blocker));
                }
            };
            if exhausted {
                SecondaryCleanupProgress::DeleteDeltas(PrefixScanProgress {
                    cursor: None,
                    counters,
                })
            } else {
                SecondaryCleanupProgress::DeleteEntries(PrefixScanProgress { cursor, counters })
            }
        }
        SecondaryCleanupProgress::DeleteDeltas(progress) => {
            let cleanup = delete_delta_and_applied_rows(
                transaction,
                scope,
                operation.index_id(),
                operation.generation(),
                progress.counters,
                limits,
            )
            .await?;
            let (counters, exhausted) = match cleanup {
                CleanupBatch::Progress {
                    counters,
                    exhausted,
                    ..
                } => (counters, exhausted),
                CleanupBatch::Blocked(blocker) => {
                    return Ok(IndexOperationStepResult::Blocked(blocker));
                }
            };
            if !exhausted {
                SecondaryCleanupProgress::DeleteDeltas(PrefixScanProgress {
                    cursor: None,
                    counters,
                })
            } else {
                SecondaryCleanupProgress::Finalize(NoCursorProgress { counters })
            }
        }
        // On an admitted store the rows are left to compactions, and the
        // commit that moves the record to `Dropped` stores their entry. On
        // any other the steps before this one deleted every row.
        SecondaryCleanupProgress::Finalize(_) if dropped::admitted(transaction).await? => {
            return Ok(IndexOperationStepResult::LeftToCompactions {
                ends: CleanupEnd::of(aborting),
                rows: DroppedGenerationRows::Secondary,
            });
        }
        SecondaryCleanupProgress::Finalize(_) => {
            return Ok(IndexOperationStepResult::Completed(if aborting {
                IndexOperationOutcome::Build(BuildOperationOutcome::Aborted)
            } else {
                IndexOperationOutcome::DropSucceeded
            }));
        }
    };
    Ok(if aborting {
        IndexOperationStepResult::Progressed(IndexOperationProgress::SecondaryBuild(
            SecondaryBuildProgress::Aborting(next),
        ))
    } else {
        IndexOperationStepResult::Progressed(IndexOperationProgress::SecondaryCleanup(next))
    })
}

async fn delete_generation_rows(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    progress: &PrefixScanProgress,
    entity_kind: IndexElementKind,
    limits: SearchIndexBatchLimits,
) -> Result<CleanupBatch> {
    let mut accounting = BatchAccounting::new(progress.counters, limits);
    let mut cursor = progress.cursor.clone();
    let mut exhausted = true;
    let cursor_kind = match progress.cursor.as_ref() {
        None => None,
        Some(cursor) => {
            let IndexKey::Data { kind, .. } = IndexKey::parse_from_slice(scope, cursor.as_bytes())?
            else {
                return Err(corruption("secondary cleanup cursor is not a data key"));
            };
            Some(match kind {
                ScopedKey::SecondaryEntry(_) => RecordKind::SecondaryEntry,
                ScopedKey::SecondaryEqualityBitmap(_) => RecordKind::SecondaryEqualityBitmap,
                ScopedKey::IndexRecord(_)
                | ScopedKey::Operation(_)
                | ScopedKey::BuildDelta(_)
                | ScopedKey::AppliedState(_)
                | ScopedKey::TextManifestRoot(_)
                | ScopedKey::TextManifestPage(_)
                | ScopedKey::TextBuildArtifact(_)
                | ScopedKey::TextEntityState(_)
                | ScopedKey::VectorPartitionMapping(_)
                | ScopedKey::TextCorpusStatistics(_)
                | ScopedKey::TextTermStatistics(_)
                | ScopedKey::TextStatisticsEntity(_)
                | ScopedKey::IndexOperationQueue(_)
                | ScopedKey::IndexOperationRow(_) => {
                    return Err(corruption(
                        "secondary cleanup cursor is outside its entry lanes",
                    ));
                }
            })
        }
    };
    for kind in [
        RecordKind::SecondaryEntry,
        RecordKind::SecondaryEqualityBitmap,
    ] {
        if cursor_kind.is_some_and(|cursor_kind| cursor_kind != kind)
            && kind == RecordKind::SecondaryEntry
        {
            continue;
        }
        let prefix = if kind == RecordKind::SecondaryEqualityBitmap {
            IndexKey::data_prefix(
                scope,
                ScopedKey::secondary_equality_bitmap_prefix(index_id, generation, entity_kind),
            )
        } else {
            generation_prefix(scope, kind, index_id, generation)
        };
        let start = if cursor_kind == Some(kind) {
            cursor_suffix(&prefix, progress.cursor.as_ref())?
                .map_or(Bound::Unbounded, Bound::Excluded)
        } else {
            Bound::Unbounded
        };
        let mut rows = transaction
            .scan_prefix(&prefix, (start, Bound::<Bytes>::Unbounded))
            .await?;
        while accounting.can_read_another() {
            let Some(row) = rows.next().await? else {
                cursor = None;
                break;
            };
            let input_bytes = row.key.len().saturating_add(row.value.len()) as u64;
            let mut plan = EntityWritePlan::default();
            plan.delete(row.key.clone());
            let parsed_key = IndexKey::parse_from_slice(scope, &row.key)?;
            let is_bitmap = matches!(
                &parsed_key,
                IndexKey::Data {
                    kind: ScopedKey::SecondaryEqualityBitmap(_),
                    ..
                }
            );
            let force_indivisible_bitmap_delete =
                is_bitmap && accounting.is_empty() && accounting.can_admit_output(&plan);
            if (!accounting.can_admit_input(input_bytes) && !force_indivisible_bitmap_delete)
                || !accounting.can_admit_output(&plan)
            {
                if accounting.is_empty() {
                    let entity_id = match parsed_key {
                        IndexKey::Data {
                            kind: ScopedKey::SecondaryEntry(key),
                            ..
                        } => decode_secondary_entry_value(
                            index_id,
                            generation,
                            key.lane(),
                            &row.value,
                        )?,
                        IndexKey::Data {
                            kind: ScopedKey::SecondaryEqualityBitmap(_),
                            ..
                        } => SecondaryEqualityBitmapValue::decode(&row.value)?
                            .ids()
                            .iter()
                            .next()
                            .map(IndexEntityId::new)
                            .unwrap_or_else(IndexEntityId::initial),
                        IndexKey::Global { .. } | IndexKey::Data { .. } => {
                            return Err(corruption(
                                "secondary cleanup prefix yielded another key kind",
                            ));
                        }
                    };
                    return Ok(CleanupBatch::Blocked(
                        IndexOperationBlocker::OversizedEntity {
                            entity_kind,
                            entity_id,
                            observed: input_bytes.max(plan.output_bytes),
                            limit: limits
                                .max_input_bytes()
                                .get()
                                .min(limits.max_output_bytes().get()),
                        },
                    ));
                }
                exhausted = false;
                break;
            }
            plan.stage(transaction)?;
            accounting.admit_scan(input_bytes, Some(&plan))?;
            cursor = Some(IndexCursor::try_new(row.key).map_err(operation_error)?);
        }
        if !accounting.can_read_another() {
            exhausted = false;
        }
        if !exhausted {
            break;
        }
    }
    Ok(CleanupBatch::Progress {
        cursor,
        counters: accounting.finish()?,
        exhausted,
    })
}

async fn delete_delta_and_applied_rows(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    counters: OperationCounters,
    limits: SearchIndexBatchLimits,
) -> Result<CleanupBatch> {
    let mut accounting = BatchAccounting::new(counters, limits);
    let mut exhausted = true;
    for kind in [RecordKind::BuildDelta, RecordKind::AppliedState] {
        let prefix = generation_prefix(scope, kind, index_id, generation);
        let mut rows = transaction.scan_prefix(&prefix, ..).await?;
        while accounting.can_read_another() {
            let Some(row) = rows.next().await? else {
                break;
            };
            let input_bytes = row.key.len().saturating_add(row.value.len()) as u64;
            let mut plan = EntityWritePlan::default();
            plan.delete(row.key.clone());
            if !accounting.can_admit_input(input_bytes) || !accounting.can_admit_output(&plan) {
                if accounting.is_empty() {
                    let entity = match kind {
                        RecordKind::BuildDelta => decode_delta(scope, &row.key, &row.value)?.0,
                        RecordKind::AppliedState => decode_applied(scope, &row.key, &row.value)?.0,
                        RecordKind::IndexRecord
                        | RecordKind::Operation
                        | RecordKind::SecondaryEntry
                        | RecordKind::TextManifestRoot
                        | RecordKind::TextManifestPage
                        | RecordKind::TextBuildArtifact
                        | RecordKind::TextEntityState
                        | RecordKind::VectorPartitionMapping
                        | RecordKind::TextCorpusStatistics
                        | RecordKind::TextTermStatistics
                        | RecordKind::TextStatisticsEntity
                        | RecordKind::SecondaryEqualityBitmap
                        | RecordKind::IndexOperationQueue
                        | RecordKind::IndexOperationRow => {
                            unreachable!("cleanup loop admits only delta and applied rows")
                        }
                    };
                    return Ok(CleanupBatch::Blocked(
                        IndexOperationBlocker::OversizedEntity {
                            entity_kind: entity.kind,
                            entity_id: entity.id,
                            observed: input_bytes.max(plan.output_bytes),
                            limit: limits
                                .max_input_bytes()
                                .get()
                                .min(limits.max_output_bytes().get()),
                        },
                    ));
                }
                exhausted = false;
                break;
            }
            plan.stage(transaction)?;
            accounting.admit_scan(input_bytes, Some(&plan))?;
        }
        if !accounting.can_read_another() {
            exhausted = false;
            break;
        }
        if !exhausted {
            break;
        }
    }
    Ok(CleanupBatch::Progress {
        cursor: None,
        counters: accounting.finish()?,
        exhausted,
    })
}

/// Closed result of one bounded cleanup transaction.
enum CleanupBatch {
    Progress {
        cursor: Option<IndexCursor>,
        counters: OperationCounters,
        exhausted: bool,
    },
    Blocked(IndexOperationBlocker),
}

#[cfg(any(test, feature = "index-lifecycle-testing"))]
async fn apply_active_change(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    target: &SecondaryMutationTarget,
    entity_id: IndexEntityId,
    old_value: Option<CanonicalSecondaryValue>,
    new_value: Option<CanonicalSecondaryValue>,
) -> Result<()> {
    if definition_uses_equality_bitmap(&target.definition) {
        let mut changes = BTreeMap::<Bytes, BTreeMap<u64, bool>>::new();
        if let Some(old_value) = old_value {
            let key = secondary_entry_key(
                scope,
                target.index_id,
                target.generation,
                &target.definition,
                old_value,
                entity_id,
            )?;
            changes
                .entry(key)
                .or_default()
                .insert(entity_id.get(), false);
        }
        if let Some(new_value) = new_value {
            let key = secondary_entry_key(
                scope,
                target.index_id,
                target.generation,
                &target.definition,
                new_value,
                entity_id,
            )?;
            changes
                .entry(key)
                .or_default()
                .insert(entity_id.get(), true);
        }
        return stage_bitmap_changes(transaction, &changes);
    }

    'delete_old: {
        let Some(old_value) = old_value else {
            break 'delete_old;
        };
        let old_key = secondary_entry_key(
            scope,
            target.index_id,
            target.generation,
            &target.definition,
            old_value,
            entity_id,
        )?;
        if target.definition.unique() {
            'verify_old: {
                let Some(value) = transaction.get(&old_key).await? else {
                    break 'verify_old;
                };
                let owner = decode_secondary_entry_value(
                    target.index_id,
                    target.generation,
                    definition_lane(&target.definition),
                    &value,
                )?;
                if owner != entity_id {
                    return Err(corruption(
                        "active unique secondary row belongs to another entity",
                    ));
                }
            }
        }
        transaction.delete(old_key)?;
    }
    'put_new: {
        let Some(new_value) = new_value else {
            break 'put_new;
        };
        let lane = definition_lane(&target.definition);
        let new_key = secondary_entry_key(
            scope,
            target.index_id,
            target.generation,
            &target.definition,
            new_value,
            entity_id,
        )?;
        if target.definition.unique() {
            'verify_new: {
                let Some(value) = transaction.get(&new_key).await? else {
                    break 'verify_new;
                };
                let owner =
                    decode_secondary_entry_value(target.index_id, target.generation, lane, &value)?;
                if owner != entity_id {
                    return Err(HelixDbError::UniqueConstraintViolation {
                        element: target.definition.element_kind().into(),
                        label: target.definition.label().as_str().to_string(),
                        property: target.definition.property().as_str().to_string(),
                        value: "<hashed secondary value>".to_string(),
                        existing_id: owner.get(),
                        attempted_id: entity_id.get(),
                    });
                }
            }
        }
        let value = SecondaryEntryValue {
            index_id: target.index_id,
            generation: target.generation,
            lane,
            entity_id,
        };
        transaction.put(new_key, encode_secondary_entry(&value))?;
    }
    Ok(())
}

/// Moves one entity of an Active generation without equality bitmaps from
/// `old_value` to `new_value`, deciding unique keys from the flush's
/// observations in `unique_overlay`. A unique flush calls it once to release
/// and once to claim (see [`SecondaryMutationRuntime::flush`]): releasing a
/// key another entity holds is corruption, and claiming one is a
/// [`HelixDbError::UniqueConstraintViolation`].
fn apply_active_change_from_overlay(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    target: &SecondaryMutationTarget,
    entity_id: IndexEntityId,
    old_value: Option<CanonicalSecondaryValue>,
    new_value: Option<CanonicalSecondaryValue>,
    unique_overlay: &mut BTreeMap<Bytes, Option<Bytes>>,
) -> Result<()> {
    if let Some(old_value) = old_value {
        let old_key = secondary_entry_key(
            scope,
            target.index_id,
            target.generation,
            &target.definition,
            old_value,
            entity_id,
        )?;
        if target.definition.unique() {
            let observed = unique_overlay.get_mut(&old_key).ok_or_else(|| {
                corruption("unique secondary release was not included in its observation batch")
            })?;
            if let Some(value) = observed.as_ref() {
                let owner = decode_secondary_entry_value(
                    target.index_id,
                    target.generation,
                    definition_lane(&target.definition),
                    value,
                )?;
                if owner != entity_id {
                    return Err(corruption(
                        "active unique secondary row belongs to another entity",
                    ));
                }
            }
            *observed = None;
        }
        transaction.delete(old_key)?;
    }

    if let Some(new_value) = new_value {
        let lane = definition_lane(&target.definition);
        let new_key = secondary_entry_key(
            scope,
            target.index_id,
            target.generation,
            &target.definition,
            new_value,
            entity_id,
        )?;
        let value = encode_secondary_entry(&SecondaryEntryValue {
            index_id: target.index_id,
            generation: target.generation,
            lane,
            entity_id,
        });
        if target.definition.unique() {
            let observed = unique_overlay.get_mut(&new_key).ok_or_else(|| {
                corruption("unique secondary claim was not included in its observation batch")
            })?;
            if let Some(existing) = observed.as_ref() {
                let owner = decode_secondary_entry_value(
                    target.index_id,
                    target.generation,
                    lane,
                    existing,
                )?;
                if owner != entity_id {
                    return Err(HelixDbError::UniqueConstraintViolation {
                        element: target.definition.element_kind().into(),
                        label: target.definition.label().as_str().to_string(),
                        property: target.definition.property().as_str().to_string(),
                        value: "<hashed secondary value>".to_string(),
                        existing_id: owner.get(),
                        attempted_id: entity_id.get(),
                    });
                }
            }
            *observed = Some(value.clone());
        }
        transaction.put(new_key, value)?;
    }
    Ok(())
}

/// Plans one drained delta from the entity's lifecycle rows, read through
/// the transaction.
async fn reconciliation_plan(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    state_key: IndexEntityStateKey,
    definition: &ValidatedSecondaryIndexDefinition,
    delta_state: &CoalescedBuildDeltaState,
    next_value: Option<&CanonicalSecondaryValue>,
    disposition: AppliedStateDisposition,
) -> Result<EntityReconciliation> {
    let IndexEntityStateKey {
        index_id,
        generation,
        entity,
    } = state_key;
    if entity.kind != definition.element_kind() {
        return Err(corruption(
            "secondary reconciliation entity kind disagrees with definition",
        ));
    }
    let applied_key = scoped_index_key(scope, ScopedKey::AppliedState(state_key));
    let applied_value = transaction.get(&applied_key).await?;
    let held = held_value(
        scope,
        state_key,
        &applied_key,
        applied_value.as_deref(),
        delta_state,
    )?;
    let mut unique_entries = BTreeMap::new();
    if definition.unique() {
        for key in unique_observation_keys(
            scope,
            index_id,
            generation,
            definition,
            entity.id,
            held.candidate(),
            next_value,
        )? {
            let observed = transaction.get(&key).await?;
            unique_entries.insert(key, UniqueEntry::Observed(observed));
        }
    }
    decide_reconciliation(
        transaction,
        scope,
        state_key,
        definition,
        &held,
        next_value,
        &mut unique_entries,
        disposition,
    )
    .await
}

/// What an entity's applied-state row and pending delta prove its generation
/// holds (see [`HeldValue`]).
fn held_value(
    scope: DataScope,
    state_key: IndexEntityStateKey,
    applied_key: &[u8],
    applied_value: Option<&[u8]>,
    delta_state: &CoalescedBuildDeltaState,
) -> Result<HeldValue> {
    let Some(applied) = decode_previous_applied(
        scope,
        state_key.index_id,
        state_key.generation,
        state_key.entity,
        applied_key,
        applied_value,
    )?
    else {
        return match delta_state {
            CoalescedBuildDeltaState::SecondaryBefore(before) => {
                Ok(HeldValue::Unconfirmed(before.clone()))
            }
            CoalescedBuildDeltaState::Marker => Err(corruption(
                "secondary build delta has no original value after applied-state release",
            )),
            CoalescedBuildDeltaState::VectorBefore(_) => Err(corruption(
                "secondary build delta contains vector recovery state",
            )),
        };
    };
    Ok(HeldValue::Applied(applied))
}

fn decode_previous_applied(
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    entity: IndexEntity,
    applied_key: &[u8],
    applied_value: Option<&[u8]>,
) -> Result<Option<CanonicalSecondaryValue>> {
    let Some(applied_value) = applied_value else {
        return Ok(None);
    };
    let (key_entity, applied) = decode_applied(scope, applied_key, applied_value)?;
    if key_entity != entity
        || applied.index_id != index_id
        || applied.generation != generation
        || applied.entity_kind != entity.kind
        || applied.entity_id != entity.id
    {
        return Err(corruption("secondary applied state key/value mismatch"));
    }
    match applied.state {
        AppliedFamilyState::Secondary(Some(value)) => Ok(Some(value)),
        AppliedFamilyState::Secondary(None) => {
            Err(corruption("secondary applied state names no value"))
        }
        AppliedFamilyState::Vector(_) | AppliedFamilyState::Text(_) => Err(corruption(
            "secondary generation contains another applied family",
        )),
    }
}

/// Unique entry keys one reconciliation must observe: each value in `held`
/// other than `next_value`, which it may release, and `next_value`, which it
/// claims. A key longer than storage admits names no entry and is skipped.
fn unique_observation_keys<'a>(
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    definition: &ValidatedSecondaryIndexDefinition,
    entity_id: IndexEntityId,
    held: impl IntoIterator<Item = &'a CanonicalSecondaryValue>,
    next_value: Option<&'a CanonicalSecondaryValue>,
) -> Result<Vec<Bytes>> {
    let mut keys = Vec::new();
    for value in held
        .into_iter()
        .filter(|value| Some(*value) != next_value)
        .chain(next_value)
    {
        let key = secondary_entry_key(
            scope,
            index_id,
            generation,
            definition,
            value.clone(),
            entity_id,
        )?;
        if key.len() <= STORAGE_KEY_MAX_LEN {
            keys.push(key);
        }
    }
    Ok(keys)
}

/// A unique entry as one batch's reconciliations see it.
///
/// A scan reads its source from a snapshot opened after the step's
/// transaction, so a claim an earlier entity of the batch staged can name a
/// value that entity's row holds only in that later snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
enum UniqueEntry {
    /// Read through the step's transaction.
    Observed(Option<Bytes>),
    /// Staged by an earlier reconciliation of the same batch, from the
    /// source values the batch read.
    Staged(Option<Bytes>),
}

impl UniqueEntry {
    /// The entry's encoded value, if one is present.
    fn value(&self) -> Option<&Bytes> {
        match self {
            Self::Observed(value) | Self::Staged(value) => value.as_ref(),
        }
    }
}

/// One entity's reconciliation with every unique claim decided.
enum EntityReconciliation {
    /// The writes that reconcile the entity, and the owner whose stale
    /// unique claim they take over, if any.
    Writes {
        plan: EntityWritePlan,
        released_owner: Option<IndexEntityId>,
    },
    Blocked(IndexOperationBlocker),
}

/// Plans one entity's reconciliation and decides a unique entry it must claim
/// from another entity.
///
/// Writers keep a unique generation's claims current (see
/// [`claim_while_building`]), but an entry may still name an entity whose
/// authoritative row has moved off the value since its last reconciliation:
/// a build step that read the source outside its transaction gave the entity
/// the value, or a write made before writers claimed values during builds
/// moved it. Either way it is a stale claim that the entity's pending delta
/// will release. Blocking on it would stop a build whose source holds
/// no duplicate, whichever order the claims drain in, so the claim moves to
/// `entity` here and the owner's applied row is deleted with it: the owner
/// then holds nothing until its pending delta reconciles it (see
/// [`HeldValue`]). An owner whose row still holds the value is a real
/// duplicate. Its row is read through the transaction, so a write that
/// changes it before commit makes the step retry. An owner whose claim an
/// earlier reconciliation of the same batch staged is a duplicate in the
/// source the batch read; the caller keeps both rows in the transaction's
/// read set, so a write that moves either before commit makes the step
/// retry.
#[allow(
    clippy::too_many_arguments,
    reason = "a decided reconciliation needs the transaction, exact entity, definition, held and next values, observed unique rows, and applied-state disposition"
)]
async fn decide_reconciliation(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    state_key: IndexEntityStateKey,
    definition: &ValidatedSecondaryIndexDefinition,
    held: &HeldValue,
    next_value: Option<&CanonicalSecondaryValue>,
    unique_entries: &mut BTreeMap<Bytes, UniqueEntry>,
    disposition: AppliedStateDisposition,
) -> Result<EntityReconciliation> {
    let IndexEntityStateKey {
        index_id,
        generation,
        entity,
    } = state_key;
    let applied_key = scoped_index_key(scope, ScopedKey::AppliedState(state_key));
    let mut released_owner = None;
    loop {
        let (owner, key) = match reconciliation_plan_from_observations(
            scope,
            index_id,
            generation,
            definition,
            entity,
            applied_key.clone(),
            held,
            next_value,
            unique_entries,
            disposition,
        )? {
            ReconciliationPlan::Writes(mut plan) => {
                released_owner.into_iter().for_each(|owner| {
                    plan.delete(scoped_index_key(
                        scope,
                        ScopedKey::AppliedState(IndexEntityStateKey {
                            index_id,
                            generation,
                            entity: IndexEntity {
                                kind: entity.kind,
                                id: owner,
                            },
                        }),
                    ));
                });
                return Ok(EntityReconciliation::Writes {
                    plan,
                    released_owner,
                });
            }
            ReconciliationPlan::Blocked(blocker) => {
                return Ok(EntityReconciliation::Blocked(blocker));
            }
            ReconciliationPlan::Contended { owner, key } => (owner, key),
        };
        let Some(next) = next_value else {
            return Err(corruption(
                "secondary reconciliation contended a value it does not claim",
            ));
        };
        if released_owner.is_some() {
            return Err(corruption(
                "secondary reconciliation contended a released unique claim",
            ));
        }
        // The batch read both values from one source view, which may be
        // newer than the transaction's snapshot, so the owner's row must not
        // be read through the transaction here.
        if matches!(unique_entries.get(&key), Some(UniqueEntry::Staged(_))) {
            return Ok(EntityReconciliation::Blocked(
                IndexOperationBlocker::UniquenessViolation {
                    first_entity_id: owner,
                    second_entity_id: entity.id,
                },
            ));
        }
        let owner_state = IndexEntityStateKey {
            index_id,
            generation,
            entity: IndexEntity {
                kind: entity.kind,
                id: owner,
            },
        };
        let owner_holds_value = transaction
            .get(authoritative_property_key(scope, owner_state.entity))
            .await?
            .is_some_and(|bytes| {
                decode_indexed_source(definition, &bytes, &mut view::Scratch::new())
                    .ok()
                    .and_then(|properties| {
                        canonical_value(definition, &properties, owner)
                            .ok()
                            .flatten()
                    })
                    .as_ref()
                    == Some(next)
            });
        if owner_holds_value {
            return Ok(EntityReconciliation::Blocked(
                IndexOperationBlocker::UniquenessViolation {
                    first_entity_id: owner,
                    second_entity_id: entity.id,
                },
            ));
        }
        // Every write that moves a reconciled row records a delta, so a
        // stale claim always has one pending.
        if transaction
            .get(scoped_index_key(scope, ScopedKey::BuildDelta(owner_state)))
            .await?
            .is_none()
        {
            return Err(corruption(
                "a unique secondary owner left its value without a pending delta",
            ));
        }
        unique_entries.insert(key, UniqueEntry::Staged(None));
        released_owner = Some(owner);
    }
}

/// Plans one entity's reconciliation from observed rows.
///
/// Every unique entry the plan reads must be in `unique_entries` (see
/// [`unique_observation_keys`]). A previous value is released where the
/// generation provably holds it for `entity`, and the next value is written
/// unless the applied row proves the generation already holds it. A unique
/// next value whose entry names another entity is returned as
/// [`ReconciliationPlan::Contended`] for [`decide_reconciliation`].
#[allow(
    clippy::too_many_arguments,
    reason = "reconciliation requires the exact generation, entity, held and next values, observed unique rows, and applied-state disposition"
)]
fn reconciliation_plan_from_observations(
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    definition: &ValidatedSecondaryIndexDefinition,
    entity: IndexEntity,
    applied_key: Bytes,
    held: &HeldValue,
    next_value: Option<&CanonicalSecondaryValue>,
    unique_entries: &BTreeMap<Bytes, UniqueEntry>,
    disposition: AppliedStateDisposition,
) -> Result<ReconciliationPlan> {
    let entity_id = entity.id;
    let lane = definition_lane(definition);
    let observed_owner = |key: &Bytes| -> Result<Option<IndexEntityId>> {
        unique_entries
            .get(key)
            .ok_or_else(|| {
                corruption("unique secondary entry was not observed before reconciliation")
            })?
            .value()
            .map(|value| decode_secondary_entry_value(index_id, generation, lane, value))
            .transpose()
    };
    let applied = matches!(held, HeldValue::Applied(_));
    let previous = held.candidate();
    // Only the applied row proves the generation already holds a value.
    let holds_next = applied && previous == next_value;
    let mut plan = EntityWritePlan::default();
    'release_previous: {
        let Some(previous) = previous else {
            break 'release_previous;
        };
        if Some(previous) == next_value {
            break 'release_previous;
        }
        let key = secondary_entry_key(
            scope,
            index_id,
            generation,
            definition,
            previous.clone(),
            entity_id,
        )?;
        // A build delta keeps the value an entity had, including one
        // whose entry key storage could never write.
        if key.len() > STORAGE_KEY_MAX_LEN {
            break 'release_previous;
        }
        if definition.unique() {
            match observed_owner(&key)? {
                Some(owner) if owner == entity_id => {}
                // An unconfirmed value the entry does not credit to this
                // entity is not held by it.
                Some(_) | None if !applied => break 'release_previous,
                Some(owner) => {
                    return Ok(ReconciliationPlan::Blocked(
                        IndexOperationBlocker::UniquenessViolation {
                            first_entity_id: owner,
                            second_entity_id: entity_id,
                        },
                    ));
                }
                None => {}
            }
        }
        if definition_uses_equality_bitmap(definition) {
            plan.bitmap_remove(key, entity_id);
        } else {
            plan.delete(key);
        }
    }
    'claim_next: {
        let Some(next) = next_value else {
            break 'claim_next;
        };
        let key = secondary_entry_key(
            scope,
            index_id,
            generation,
            definition,
            next.clone(),
            entity_id,
        )?;
        if definition.unique() {
            match observed_owner(&key)? {
                Some(owner) if owner == entity_id => break 'claim_next,
                // Validation applies the same checks to a row it releases.
                Some(owner) if holds_next => {
                    return Ok(ReconciliationPlan::Blocked(
                        IndexOperationBlocker::UniquenessViolation {
                            first_entity_id: owner,
                            second_entity_id: entity_id,
                        },
                    ));
                }
                Some(owner) => return Ok(ReconciliationPlan::Contended { owner, key }),
                None if holds_next => {
                    return Err(corruption("unique secondary applied state has no entry"));
                }
                None => {}
            }
        } else if holds_next {
            break 'claim_next;
        }
        if definition_uses_equality_bitmap(definition) {
            plan.bitmap_add(key, entity_id);
        } else {
            let value = SecondaryEntryValue {
                index_id,
                generation,
                lane,
                entity_id,
            };
            plan.put(key, encode_secondary_entry(&value));
        }
    }
    match (disposition, next_value) {
        (AppliedStateDisposition::Retain, Some(next)) => {
            if !holds_next {
                let value = AppliedEntityStateValue {
                    index_id,
                    generation,
                    entity_kind: entity.kind,
                    entity_id,
                    state: AppliedFamilyState::Secondary(Some(next.clone())),
                };
                plan.put(applied_key, encode_applied_state(&value));
            }
        }
        (AppliedStateDisposition::Retain, None) | (AppliedStateDisposition::Release, _) => {
            if applied {
                plan.delete(applied_key);
            }
        }
    }
    Ok(ReconciliationPlan::Writes(plan))
}

enum ReconciliationPlan {
    Writes(EntityWritePlan),
    Blocked(IndexOperationBlocker),
    /// The next value's unique entry names another entity, which only that
    /// entity's authoritative row can tell from a stale claim.
    Contended {
        owner: IndexEntityId,
        key: Bytes,
    },
}

#[derive(Default)]
struct EntityWritePlan {
    writes: Vec<EntityWrite>,
    output_bytes: u64,
}

impl EntityWritePlan {
    fn put(&mut self, key: Bytes, value: Bytes) {
        self.output_bytes = self
            .output_bytes
            .saturating_add(key.len().saturating_add(value.len()) as u64);
        self.writes.push(EntityWrite::Put { key, value });
    }

    fn delete(&mut self, key: Bytes) {
        self.output_bytes = self.output_bytes.saturating_add(key.len() as u64);
        self.writes.push(EntityWrite::Delete(key));
    }

    fn bitmap_add(&mut self, key: Bytes, entity_id: IndexEntityId) {
        self.output_bytes = self
            .output_bytes
            .saturating_add(key.len().saturating_add(core::mem::size_of::<u64>()) as u64);
        self.writes.push(EntityWrite::Bitmap {
            key,
            entity_id,
            present: true,
        });
    }

    fn bitmap_remove(&mut self, key: Bytes, entity_id: IndexEntityId) {
        self.output_bytes = self
            .output_bytes
            .saturating_add(key.len().saturating_add(core::mem::size_of::<u64>()) as u64);
        self.writes.push(EntityWrite::Bitmap {
            key,
            entity_id,
            present: false,
        });
    }

    fn stage(&self, transaction: &impl crate::transaction::Mutation) -> Result<()> {
        let mut bitmap_changes = BTreeMap::<Bytes, BTreeMap<u64, bool>>::new();
        for write in &self.writes {
            match write {
                EntityWrite::Put { key, value } => {
                    transaction.put(key, value)?;
                }
                EntityWrite::Delete(key) => transaction.delete(key)?,
                EntityWrite::Bitmap {
                    key,
                    entity_id,
                    present,
                } => {
                    bitmap_changes
                        .entry(key.clone())
                        .or_default()
                        .insert(entity_id.get(), *present);
                }
            }
        }
        stage_bitmap_changes(transaction, &bitmap_changes)?;
        Ok(())
    }
}

enum EntityWrite {
    Put {
        key: Bytes,
        value: Bytes,
    },
    Delete(Bytes),
    Bitmap {
        key: Bytes,
        entity_id: IndexEntityId,
        present: bool,
    },
}

fn stage_bitmap_changes(
    transaction: &impl crate::transaction::Mutation,
    changes: &BTreeMap<Bytes, BTreeMap<u64, bool>>,
) -> Result<()> {
    let mut merges = transaction.merge_batch(changes.len())?;
    for (key, members) in changes {
        let mut delta = BitmapMembershipDelta::default();
        for (&entity_id, &present) in members {
            if present {
                delta.add(entity_id);
            } else {
                delta.remove(entity_id);
            }
        }
        merges.bitmap(crate::transaction::merges::Key::Encoded(key), &delta)?;
    }
    merges.stage()?;
    Ok(())
}

/// One transaction's batch budgets, shared by every stage of a step.
struct BatchAccounting {
    counters: OperationCounters,
    limits: SearchIndexBatchLimits,
    entities: usize,
    input_bytes: u64,
    output_operations: u64,
    output_bytes: u64,
}

impl BatchAccounting {
    fn new(counters: OperationCounters, limits: SearchIndexBatchLimits) -> Self {
        Self {
            counters,
            limits,
            entities: 0,
            input_bytes: 0,
            output_operations: 0,
            output_bytes: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.entities == 0
    }

    fn can_read_another(&self) -> bool {
        self.entities < self.limits.max_entities().get()
    }

    fn can_admit_input(&self, bytes: u64) -> bool {
        self.input_bytes.saturating_add(bytes) <= self.limits.max_input_bytes().get()
    }

    fn can_admit_output(&self, plan: &EntityWritePlan) -> bool {
        self.output_operations
            .saturating_add(plan.writes.len() as u64)
            <= self.limits.max_output_operations().get()
            && self.output_bytes.saturating_add(plan.output_bytes)
                <= self.limits.max_output_bytes().get()
    }

    fn admit_scan(&mut self, input_bytes: u64, plan: Option<&EntityWritePlan>) -> Result<()> {
        self.entities += 1;
        self.input_bytes = checked_add(self.input_bytes, input_bytes, "batch input bytes")?;
        let Some(plan) = plan else {
            return Ok(());
        };
        self.output_operations = checked_add(
            self.output_operations,
            plan.writes.len() as u64,
            "batch output operations",
        )?;
        self.output_bytes =
            checked_add(self.output_bytes, plan.output_bytes, "batch output bytes")?;
        Ok(())
    }

    fn finish(self) -> Result<OperationCounters> {
        Ok(OperationCounters {
            entities: checked_add(
                self.counters.entities,
                self.entities as u64,
                "cumulative entities",
            )?,
            input_bytes: checked_add(
                self.counters.input_bytes,
                self.input_bytes,
                "cumulative input bytes",
            )?,
            output_operations: checked_add(
                self.counters.output_operations,
                self.output_operations,
                "cumulative output operations",
            )?,
            output_bytes: checked_add(
                self.counters.output_bytes,
                self.output_bytes,
                "cumulative output bytes",
            )?,
        })
    }
}

pub(crate) fn canonical_value(
    definition: &ValidatedSecondaryIndexDefinition,
    properties: &[Property],
    _entity_id: IndexEntityId,
) -> std::result::Result<Option<CanonicalSecondaryValue>, SecondaryValueError> {
    let matches_label = properties.iter().any(|property| {
        property.name == "$label" && property.value.as_str() == Some(definition.label().as_str())
    });
    if !matches_label {
        return Ok(None);
    }
    let Some(property) = properties
        .iter()
        .find(|property| property.name == definition.property().as_str())
    else {
        return Ok(None);
    };
    Ok(match definition {
        ValidatedSecondaryIndexDefinition::NodeEquality { .. }
        | ValidatedSecondaryIndexDefinition::EdgeEquality { .. } => {
            match project_equality_value(&property.value) {
                EqualityValueProjection::Indexed(value) => {
                    Some(CanonicalSecondaryValue::equality(value))
                }
                EqualityValueProjection::AuthoritativeNull
                | EqualityValueProjection::NonReflexive => None,
                EqualityValueProjection::Unsupported(value_type) => {
                    return Err(SecondaryValueError::UnsupportedEquality(value_type));
                }
                EqualityValueProjection::Oversized {
                    encoded_len,
                    maximum,
                } => {
                    return Err(SecondaryValueError::Oversized {
                        encoded_len,
                        maximum,
                    });
                }
            }
        }
        ValidatedSecondaryIndexDefinition::NodeRange { direction, .. }
        | ValidatedSecondaryIndexDefinition::EdgeRange { direction, .. } => {
            let physical_direction = match direction {
                RangeIndexDirection::Asc => {
                    crate::encoding::indexes::range::RangeIndexDirection::Asc
                }
                RangeIndexDirection::Desc => {
                    crate::encoding::indexes::range::RangeIndexDirection::Desc
                }
            };
            match project_range_value(&property.value, physical_direction) {
                RangeValueProjection::Indexed(value) => Some(CanonicalSecondaryValue::range(value)),
                RangeValueProjection::Unsupported(value_type) => {
                    return Err(SecondaryValueError::UnsupportedRange(value_type));
                }
                RangeValueProjection::NaN => return Err(SecondaryValueError::NaNRange),
                RangeValueProjection::Oversized {
                    encoded_len,
                    maximum,
                } => {
                    return Err(SecondaryValueError::Oversized {
                        encoded_len,
                        maximum,
                    });
                }
            }
        }
    })
}

/// Project a value about to be written. Storage writes keys of at most
/// [`STORAGE_KEY_MAX_LEN`] bytes, so a value whose entry key in this scope is
/// longer is oversized: a statement writing it fails and a build over it
/// blocks. A value being replaced was written or never had a key, and reads
/// of a longer key find nothing, so only values being written check it.
pub(crate) fn storable_value(
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    definition: &ValidatedSecondaryIndexDefinition,
    properties: &[Property],
    entity_id: IndexEntityId,
) -> std::result::Result<Option<CanonicalSecondaryValue>, SecondaryValueError> {
    let Some(value) = canonical_value(definition, properties, entity_id)? else {
        return Ok(None);
    };
    let encoded_len = prepare_secondary_entry_key(
        scope,
        index_id,
        generation,
        definition,
        value.clone(),
        entity_id,
    )
    .expect("a value within its format limit forms a valid entry key")
    .encoded_len();
    if encoded_len > STORAGE_KEY_MAX_LEN {
        return Err(SecondaryValueError::Oversized {
            encoded_len,
            maximum: STORAGE_KEY_MAX_LEN,
        });
    }
    Ok(Some(value))
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum SecondaryValueError {
    UnsupportedEquality(&'static str),
    UnsupportedRange(&'static str),
    NaNRange,
    Oversized { encoded_len: usize, maximum: usize },
}

fn mutation_value_error(
    definition: &ValidatedSecondaryIndexDefinition,
    entity_id: IndexEntityId,
    error: SecondaryValueError,
) -> HelixDbError {
    match error {
        SecondaryValueError::UnsupportedEquality(value_type) if definition.unique() => {
            HelixDbError::UnsupportedUniqueIndexValueType {
                element: definition.element_kind().into(),
                label: definition.label().as_str().to_string(),
                property: definition.property().as_str().to_string(),
                entity_id: entity_id.get(),
                value_type: value_type.to_string(),
            }
        }
        SecondaryValueError::UnsupportedEquality(value_type) => {
            SecondaryIndexValueError::UnsupportedEqualityValue { value_type }.into()
        }
        SecondaryValueError::UnsupportedRange(value_type) => {
            SecondaryIndexValueError::UnsupportedRangeValue { value_type }.into()
        }
        SecondaryValueError::NaNRange => SecondaryIndexValueError::NaNRangeValue.into(),
        SecondaryValueError::Oversized {
            encoded_len,
            maximum,
        } => SecondaryIndexValueError::EncodedKeyTooLarge {
            encoded_len,
            maximum,
        }
        .into(),
    }
}

/// Reads one exact Active equality generation from its typed physical row.
///
/// The caller must run this function inside the request lease batch associated
/// with `handle`. Unique entries and V4 non-unique bitmaps each use one point
/// read. Null and values no lane can encode are answered by the verified
/// label rows outside the lane (see [`unindexed_label_rows`]).
#[cfg(any(test, feature = "index-lifecycle-testing"))]
pub(crate) async fn lookup_active_equality_generation(
    reader: &(impl DbReadOps + Send + Sync),
    handle: &ActiveIndexHandle,
    value: &PropertyValue,
) -> Result<roaring::RoaringTreemap> {
    exact::lookup_active_equality_generation_admitted(
        reader,
        handle,
        value,
        ReaderStorageCompatibility::Current,
        None,
        &|| Ok(()),
    )
    .await
    .map(crate::query_resources::bitmap::Bitmap::into_unbudgeted)
}

/// Owners of `values` in one Active unique node or edge equality generation,
/// read unbudgeted (see [`exact::lookup_active_unique_equality_batch_admitted`]).
#[cfg(test)]
pub(crate) async fn lookup_active_unique_equality_batch(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    values: &[PropertyValue],
) -> Result<roaring::RoaringTreemap> {
    exact::lookup_active_unique_equality_batch_admitted(reader, handle, values, None)
        .await
        .map(crate::query_resources::bitmap::Bitmap::into_unbudgeted)
}

/// One label-scoped property whose rows an equality lane may not hold.
#[derive(Debug, Clone, Copy)]
pub(crate) struct UnindexedLabel<'a> {
    pub(crate) scope: DataScope,
    pub(crate) kind: IndexElementKind,
    pub(crate) label: &'a str,
    pub(crate) property: &'a str,
}

/// A `within` set at most this large is verified directly: reading its
/// records costs at most this many rows in four `multi_get`s, while the label
/// bitmap and the lane scan grow with the label.
pub(crate) const DIRECT_UNINDEXED_VERIFICATION_ROWS: u64 =
    4 * helix_planner::cost::RECORD_BATCH_ROWS;

/// Whether [`unindexed_label_rows`] may read the label bitmap and scan the
/// equality lane at the same time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LabelLaneReads {
    /// Both reads are in flight together.
    Concurrent,
    /// The label bitmap is read first, then the lane: a caller with no free
    /// read in its request's budget keeps one read in flight.
    Sequential,
}

/// Candidate rows of `label` that no entry of the Active equality generation
/// `lane` holds, narrowed to `within` when it is given.
///
/// Writes reject values a lane cannot encode, so the rows outside the lane
/// are exactly the label rows whose property is missing, null or NaN (and
/// label-bitmap IDs whose record no longer carries the label). With no Active
/// generation (`lane` is `None`) every label row is a candidate. No row
/// outside the label is ever read.
///
/// A `within` of at most [`DIRECT_UNINDEXED_VERIFICATION_ROWS`] IDs is
/// returned as it is, without reading the label bitmap or scanning the lane,
/// so a selective intersection never pays for the whole label. It may then
/// hold rows of other labels or rows the lane holds: callers verify every
/// candidate with [`verified_unindexed_rows`], which drops rows outside the
/// label, and whose `accept` rejects every value a lane holds (null, or a
/// value no lane can encode) unless the caller unites the result with the
/// lane's own rows for those values anyway.
///
/// The lane scan checks `deadline` before every row it reads, so an expired
/// request stops scanning a large lane.
pub(crate) async fn unindexed_label_rows(
    reader: &(impl DbReadOps + Send + Sync),
    label: UnindexedLabel<'_>,
    compatibility: ReaderStorageCompatibility,
    lane: Option<&ActiveIndexHandle>,
    within: Option<&roaring::RoaringTreemap>,
    reads: LabelLaneReads,
    deadline: &(impl Fn() -> Result<()> + Sync),
) -> Result<roaring::RoaringTreemap> {
    if let Some(within) = within.filter(|within| within.len() <= DIRECT_UNINDEXED_VERIFICATION_ROWS)
    {
        return Ok(within.clone());
    }
    let rows = async {
        record_equality_point_read();
        match label.kind {
            IndexElementKind::Node => {
                crate::search::read_node_label(
                    reader,
                    compatibility.label_rows(),
                    label.label,
                    label.scope,
                    None,
                )
                .await
            }
            IndexElementKind::Edge => {
                crate::search::read_global_edge_label(
                    reader,
                    compatibility.label_rows(),
                    label.label,
                    label.scope,
                    None,
                )
                .await
            }
        }
        .map(crate::query_resources::bitmap::Bitmap::into_unbudgeted)
    };
    let held = async {
        let Some(handle) = lane else {
            return Ok(roaring::RoaringTreemap::new());
        };
        let lane = EqualityLane {
            handle: handle.clone(),
            compatibility,
        };
        exact::equality_lane_rows(reader, lane, deadline).await
    };
    let (mut candidates, held) = match reads {
        LabelLaneReads::Concurrent => futures::try_join!(rows, held)?,
        LabelLaneReads::Sequential => (rows.await?, held.await?),
    };
    candidates -= held;
    if let Some(within) = within {
        candidates &= within;
    }
    Ok(candidates)
}

/// Every entity one Active range generation holds, from one sequential scan of
/// its lane's keys, checking `deadline` before every entry.
pub(crate) async fn range_lane_owners(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    deadline: &(impl Fn() -> Result<()> + Sync),
) -> Result<roaring::RoaringTreemap> {
    let Some(
        definition @ (ValidatedSecondaryIndexDefinition::NodeRange { .. }
        | ValidatedSecondaryIndexDefinition::EdgeRange { .. }),
    ) = handle.secondary_definition()
    else {
        return Err(corruption(
            "range lane scan requires an Active range definition",
        ));
    };
    let scope = handle.scope();
    let lane = definition_lane(definition);
    let prefix = IndexKey::data_prefix(
        scope,
        ScopedKey::secondary_lane_prefix(handle.index_id(), handle.generation(), lane),
    );
    let mut held = roaring::RoaringTreemap::new();
    let mut rows = reader.scan_prefix(&prefix, ..).await?;
    loop {
        deadline()?;
        let Some(row) = rows.next().await? else {
            break;
        };
        let IndexKey::Data {
            kind: ScopedKey::SecondaryEntry(entry),
            ..
        } = IndexKey::parse_from_slice(scope, &row.key)?
        else {
            return Err(corruption(
                "secondary range lane prefix yielded another key kind",
            ));
        };
        if entry.index_id() != handle.index_id()
            || entry.generation() != handle.generation()
            || entry.lane() != lane
        {
            return Err(corruption(
                "secondary range entry escaped its exact serving prefix",
            ));
        }
        let Some(owner) = entry.entity_id() else {
            return Err(corruption("secondary range entry omitted its owner"));
        };
        let value_owner =
            decode_secondary_entry_value(handle.index_id(), handle.generation(), lane, &row.value)?;
        if owner != value_owner {
            return Err(corruption(
                "secondary range entry key/value owners disagree",
            ));
        }
        held.insert(owner.get());
    }
    Ok(held)
}
/// The `candidates` whose record carries `label.label` and whose
/// `label.property` (`None` when missing) passes `accept`.
///
/// Records are read in multi-gets of
/// [`helix_planner::cost::RECORD_BATCH_ROWS`] keys, so memory stays bounded
/// by one batch of records plus the result. `deadline` is checked before
/// every batch, so an expired request stops reading records. With a
/// `budget`, each batch's raw records and the one record being decoded are
/// admitted before they are read, and the result as it grows.
pub(crate) async fn verified_unindexed_rows(
    reader: &(impl DbReadOps + Sync),
    label: UnindexedLabel<'_>,
    candidates: roaring::RoaringTreemap,
    accept: impl Fn(Option<&PropertyValue>) -> bool,
    deadline: &(impl Fn() -> Result<()> + Sync),
    budget: Option<&crate::query_resources::Budget>,
) -> Result<crate::query_resources::bitmap::Bitmap> {
    const BATCH: usize = helix_planner::cost::RECORD_BATCH_ROWS as usize;
    let mut ids = candidates.into_iter();
    let mut verified = crate::query_resources::bitmap::Builder::new(budget)?;
    let mut scratch = view::Scratch::new();
    loop {
        deadline()?;
        let batch = ids.by_ref().take(BATCH).collect::<Vec<_>>();
        if batch.is_empty() {
            return Ok(verified.finish());
        }
        #[cfg(any(test, feature = "bench-internals"))]
        batch.iter().for_each(|_| record(ReadKind::Graph));
        let keys = batch
            .iter()
            .map(|id| {
                authoritative_property_key(
                    label.scope,
                    IndexEntity {
                        kind: label.kind,
                        id: IndexEntityId::new(*id),
                    },
                )
            })
            .collect::<Vec<_>>();
        if let Some(budget) = budget {
            budget.record_reads(crate::query_resources::StorageReadUsage {
                multi_get_batches: 1,
                multi_get_keys: keys.len(),
                ..Default::default()
            });
        }
        let records = reader.multi_get(&keys).await?;
        // Raw records stay held while one at a time is decoded, at the common
        // hydration decoder bound of 32 bytes per raw byte.
        let _records_memory = budget
            .map(|budget| {
                let records = records.iter().flatten();
                budget.reserve(
                    records
                        .clone()
                        .fold(0_usize, |bytes, record| bytes.saturating_add(record.len()))
                        .saturating_add(
                            records
                                .map(Bytes::len)
                                .max()
                                .unwrap_or(0)
                                .saturating_mul(32),
                        ),
                )
            })
            .transpose()?;
        for (id, record) in batch.into_iter().zip(records) {
            let Some(record) = record else {
                continue;
            };
            let properties = view::decode_selected(&record, &mut scratch, |name| {
                name == "$label" || name == label.property
            })?;
            let carries_label = properties.iter().any(|property| {
                property.name == "$label" && property.value.as_str() == Some(label.label)
            });
            let value = properties
                .iter()
                .find(|property| property.name == label.property)
                .map(|property| &property.value);
            if carries_label && accept(value) {
                verified.insert(id)?;
            }
        }
    }
}

/// Verify one unique hit against its authoritative graph row in the same view.
/// Raw property bytes remain admitted while the shared owned decoder runs.
async fn authoritative_equality_matches(
    reader: &(impl DbReadOps + Sync),
    scope: DataScope,
    definition: &ValidatedSecondaryIndexDefinition,
    entity_id: IndexEntityId,
    query: &PropertyValue,
    budget: Option<&crate::query_resources::Budget>,
) -> Result<bool> {
    let entity = IndexEntity {
        kind: definition.element_kind(),
        id: entity_id,
    };
    let _key_memory = budget
        .map(|budget| {
            budget.reserve(
                scope
                    .encoded_len()
                    .saturating_add(size_of::<u8>() + size_of::<u64>()),
            )
        })
        .transpose()?;
    let key = authoritative_property_key(scope, entity);
    if let Some(budget) = budget {
        budget.record_reads(crate::query_resources::StorageReadUsage {
            point_gets: 1,
            ..Default::default()
        });
    }
    let Some(bytes) = reader.get(key).await? else {
        return Ok(false);
    };
    // Match the common hydration decoder bound plus its retained raw bytes.
    let _properties_memory = budget
        .map(|budget| budget.reserve(bytes.len().saturating_mul(33)))
        .transpose()?;
    let properties = decode_indexed_source(definition, &bytes, &mut view::Scratch::new())?;
    Ok(properties_match_definition(definition, &properties)
        && properties
            .iter()
            .find(|property| property.name == definition.property().as_str())
            .is_some_and(|property| property.value.eq_value(query)))
}

/// Decodes the properties of a stored source row that [`canonical_value`]
/// and [`properties_match_definition`] read, the label and the indexed
/// property, in stored order with duplicates. Every other property is left
/// undecoded.
///
/// Validation and errors are those of the full row decoder, and both
/// readers answer on the result exactly as on the complete row. A change to
/// what they read must change this selection with it, and the wider one
/// [`authoritative_range_matches`] makes for its residual ranges.
fn decode_indexed_source(
    definition: &ValidatedSecondaryIndexDefinition,
    bytes: &[u8],
    scratch: &mut view::Scratch,
) -> std::result::Result<Vec<Property>, crate::encoding::error::EncodingError> {
    view::decode_selected(bytes, scratch, |name| {
        name == "$label" || name == definition.property().as_str()
    })
}

fn properties_match_definition(
    definition: &ValidatedSecondaryIndexDefinition,
    properties: &[Property],
) -> bool {
    properties.iter().any(|property| {
        property.name == "$label" && property.value.as_str() == Some(definition.label().as_str())
    })
}

/// One exact typed range predicate evaluated by managed secondary serving.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SecondaryRangeQuery {
    Lower {
        value: PropertyValue,
        inclusive: bool,
    },
    Upper {
        value: PropertyValue,
        inclusive: bool,
    },
    Between {
        lower: PropertyValue,
        lower_inclusive: bool,
        upper: PropertyValue,
        upper_inclusive: bool,
    },
}

/// Scans one exact Active range generation in its configured physical order.
///
/// Storage bounds use typed, self-delimiting payloads. Every candidate is then
/// checked against authoritative graph state before it can consume `limit`.
#[cfg(test)]
pub(crate) async fn scan_active_range_generation(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    query: Option<&SecondaryRangeQuery>,
    limit: Option<usize>,
) -> Result<Vec<u64>> {
    scan_active_range_generation_ordered(
        reader,
        handle,
        query,
        helix_planner::ir::RangeScanIteration::Forward,
        limit,
        &[],
        &[],
        &exact::UnobservedRangeScan,
    )
    .await
}

/// Produces suffix bounds for one generation/lane `scan_prefix` call.
///
/// `None` is an empty range: inverted bounds, and bounds a range lane cannot
/// encode (null, bool, NaN, or a value of no range domain) or cannot order
/// against each other (different domains). A row's value compares with such a
/// bound in no domain, so the per-row predicate is false for every row. An
/// oversized bound stays an error; it reads nothing.
fn secondary_range_scan_bounds(
    direction: StorageRangeIndexDirection,
    query: &SecondaryRangeQuery,
) -> Result<Option<(Bound<Bytes>, Bound<Bytes>)>> {
    let physical = |value: &PropertyValue| project_query_range_value(value, direction);
    Ok(Some(match query {
        SecondaryRangeQuery::Lower { value, inclusive } => {
            let Some(value) = physical(value)? else {
                return Ok(None);
            };
            let (domain_start, domain_end) = value.domain_key_bounds();
            match direction {
                StorageRangeIndexDirection::Asc => (
                    if *inclusive {
                        Bound::Included(value.entity_key_suffix(u64::MIN))
                    } else {
                        Bound::Excluded(value.entity_key_suffix(u64::MAX))
                    },
                    domain_end,
                ),
                StorageRangeIndexDirection::Desc => (
                    domain_start,
                    if *inclusive {
                        Bound::Included(value.entity_key_suffix(u64::MAX))
                    } else {
                        Bound::Excluded(value.entity_key_suffix(u64::MIN))
                    },
                ),
            }
        }
        SecondaryRangeQuery::Upper { value, inclusive } => {
            let Some(value) = physical(value)? else {
                return Ok(None);
            };
            let (domain_start, domain_end) = value.domain_key_bounds();
            match direction {
                StorageRangeIndexDirection::Asc => (
                    domain_start,
                    if *inclusive {
                        Bound::Included(value.entity_key_suffix(u64::MAX))
                    } else {
                        Bound::Excluded(value.entity_key_suffix(u64::MIN))
                    },
                ),
                StorageRangeIndexDirection::Desc => (
                    if *inclusive {
                        Bound::Included(value.entity_key_suffix(u64::MIN))
                    } else {
                        Bound::Excluded(value.entity_key_suffix(u64::MAX))
                    },
                    domain_end,
                ),
            }
        }
        SecondaryRangeQuery::Between {
            lower,
            lower_inclusive,
            upper,
            upper_inclusive,
        } => {
            let Some(ordering) = lower.compare(upper) else {
                return Ok(None);
            };
            if ordering.is_gt() || (ordering.is_eq() && (!*lower_inclusive || !*upper_inclusive)) {
                return Ok(None);
            }
            let (Some(lower), Some(upper)) = (physical(lower)?, physical(upper)?) else {
                return Ok(None);
            };
            match direction {
                StorageRangeIndexDirection::Asc => (
                    if *lower_inclusive {
                        Bound::Included(lower.entity_key_suffix(u64::MIN))
                    } else {
                        Bound::Excluded(lower.entity_key_suffix(u64::MAX))
                    },
                    if *upper_inclusive {
                        Bound::Included(upper.entity_key_suffix(u64::MAX))
                    } else {
                        Bound::Excluded(upper.entity_key_suffix(u64::MIN))
                    },
                ),
                StorageRangeIndexDirection::Desc => (
                    if *upper_inclusive {
                        Bound::Included(upper.entity_key_suffix(u64::MIN))
                    } else {
                        Bound::Excluded(upper.entity_key_suffix(u64::MAX))
                    },
                    if *lower_inclusive {
                        Bound::Included(lower.entity_key_suffix(u64::MAX))
                    } else {
                        Bound::Excluded(lower.entity_key_suffix(u64::MIN))
                    },
                ),
            }
        }
    }))
}

/// The range-lane encoding of a query bound, or `None` when no range lane
/// entry can compare with it.
fn project_query_range_value(
    value: &PropertyValue,
    direction: StorageRangeIndexDirection,
) -> Result<Option<CanonicalRangeValue>> {
    match project_range_value(value, direction) {
        RangeValueProjection::Indexed(value) => Ok(Some(value)),
        RangeValueProjection::Unsupported(_) | RangeValueProjection::NaN => Ok(None),
        RangeValueProjection::Oversized {
            encoded_len,
            maximum,
        } => Err(SecondaryIndexValueError::EncodedKeyTooLarge {
            encoded_len,
            maximum,
        }
        .into()),
    }
}

fn secondary_range_query_matches(query: &SecondaryRangeQuery, value: &PropertyValue) -> bool {
    match query {
        SecondaryRangeQuery::Lower {
            value: lower,
            inclusive,
        } => value
            .compare(lower)
            .is_some_and(|ordering| ordering.is_gt() || (*inclusive && ordering.is_eq())),
        SecondaryRangeQuery::Upper {
            value: upper,
            inclusive,
        } => value
            .compare(upper)
            .is_some_and(|ordering| ordering.is_lt() || (*inclusive && ordering.is_eq())),
        SecondaryRangeQuery::Between {
            lower,
            lower_inclusive,
            upper,
            upper_inclusive,
        } => {
            let lower_matches = value
                .compare(lower)
                .is_some_and(|ordering| ordering.is_gt() || (*lower_inclusive && ordering.is_eq()));
            let upper_matches = value
                .compare(upper)
                .is_some_and(|ordering| ordering.is_lt() || (*upper_inclusive && ordering.is_eq()));
            lower_matches && upper_matches
        }
    }
}

/// A range predicate on another property of a range scan's label, checked on
/// each scanned row's authoritative record instead of read from its own index.
///
/// It admits exactly the rows that property's range index would serve for
/// `query`: rows whose value the index can encode and `query` admits. A row
/// without the property, or with a value of another domain, is never admitted.
///
/// [Raced](Self::raced), the scan also reads the property's own index in
/// step with its own, so a scan without a limit reads the records of
/// whichever of the two ranges ends first, never more.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ResidualRange {
    property: String,
    direction: StorageRangeIndexDirection,
    query: Option<SecondaryRangeQuery>,
    /// The property's own range index, when the scan races it.
    index: Option<ActiveIndexHandle>,
}

impl ResidualRange {
    /// The residual check of `query` on `property`, or `None` when the index
    /// would serve no row for it: inverted bounds, or bounds it cannot encode
    /// or order. An oversized bound is the error the index scan reports.
    pub(crate) fn new(
        property: String,
        direction: StorageRangeIndexDirection,
        query: Option<SecondaryRangeQuery>,
    ) -> Result<Option<Self>> {
        let servable = match &query {
            Some(query) => secondary_range_scan_bounds(direction, query)?.is_some(),
            None => true,
        };
        Ok(servable.then_some(Self {
            property,
            direction,
            query,
            index: None,
        }))
    }

    /// The direction of the property's range index.
    pub(crate) const fn direction(&self) -> StorageRangeIndexDirection {
        self.direction
    }

    /// This check, raced against the scan that makes it on `index`, the
    /// property's own range index; see [`scan_active_range_generation_ordered`].
    ///
    /// An index of another family, property or direction is corruption.
    pub(crate) fn raced(self, index: ActiveIndexHandle) -> Result<Self> {
        let Some(
            definition @ (ValidatedSecondaryIndexDefinition::NodeRange { .. }
            | ValidatedSecondaryIndexDefinition::EdgeRange { .. }),
        ) = index.secondary_definition()
        else {
            return Err(corruption("a raced range check received a non-range index"));
        };
        let direction = match definition.direction() {
            RangeIndexDirection::Asc => StorageRangeIndexDirection::Asc,
            RangeIndexDirection::Desc => StorageRangeIndexDirection::Desc,
        };
        if definition.property().as_str() != self.property || direction != self.direction {
            return Err(corruption(
                "a raced range check received another property's index",
            ));
        }
        Ok(Self {
            index: Some(index),
            ..self
        })
    }

    /// Whether the first stored value of the property in `properties` is admitted.
    fn admits(&self, properties: &[Property]) -> bool {
        properties
            .iter()
            .find(|property| property.name == self.property)
            .is_some_and(|property| {
                matches!(
                    project_range_value(&property.value, self.direction),
                    RangeValueProjection::Indexed(_)
                ) && self
                    .query
                    .as_ref()
                    .is_none_or(|query| secondary_range_query_matches(query, &property.value))
            })
    }
}

/// An equality on another property of a range scan's label whose value no
/// equality index holds (a null, or a value the index cannot encode), checked
/// on each scanned row's authoritative record.
///
/// It admits a row whose first stored value of the property equals the value,
/// a missing property reading as null. Those are the rows a read of the
/// label's rows outside the equality index admits, without reading them: an
/// indexed row holds a value the index can encode, which equals neither a
/// null nor a value the index cannot encode. That rests on writes rejecting
/// values the index cannot encode, and on parameters arriving with a nonempty
/// list of datetimes as [`PropertyValue::DateTimeArray`], never as the generic
/// array that equals it. An empty list arrives as the generic array, which
/// equals an empty [`PropertyValue::DateTimeArray`]; no write stores one, so
/// no row holds a value it equals.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ResidualEquality {
    property: String,
    value: PropertyValue,
    /// The property's own equality lane, which holds no row the check admits.
    lane: Option<EqualityLane>,
}

impl ResidualEquality {
    /// The residual check that `property` equals `value`, or `None` when an
    /// equality index holds `value` (an indexed or non-reflexive one), which is
    /// read from the index instead.
    pub(crate) fn new(property: &str, value: PropertyValue) -> Option<Self> {
        match prepare_equality_value(&value) {
            EqualityValueProjection::Indexed(_) | EqualityValueProjection::NonReflexive => None,
            EqualityValueProjection::AuthoritativeNull
            | EqualityValueProjection::Unsupported(_)
            | EqualityValueProjection::Oversized { .. } => Some(Self {
                property: property.to_owned(),
                value,
                lane: None,
            }),
        }
    }

    /// This check, for a scan that reads `lane`, the property's Active
    /// equality lane in the scan's own view, to skip the records of rows it
    /// holds; see [`scan_active_range_generation_ordered`].
    ///
    /// A lane of another family or property is corruption.
    pub(crate) fn skipping_rows_of(self, lane: EqualityLane) -> Result<Self> {
        let Some(
            definition @ (ValidatedSecondaryIndexDefinition::NodeEquality { .. }
            | ValidatedSecondaryIndexDefinition::EdgeEquality { .. }),
        ) = lane.handle.secondary_definition()
        else {
            return Err(corruption(
                "an equality check received a non-equality index",
            ));
        };
        if definition.property().as_str() != self.property {
            return Err(corruption(
                "an equality check received another property's index",
            ));
        }
        Ok(Self {
            lane: Some(lane),
            ..self
        })
    }

    /// Whether the value is one an equality index rejects on write. Writes and
    /// backfill reject such a value, so no row of a label whose index on the
    /// property is Active holds it, and the check admits none of them. A null
    /// is not one: every row without the property holds it.
    pub(crate) fn rejected_by_index(&self) -> bool {
        matches!(
            prepare_equality_value(&self.value),
            EqualityValueProjection::Unsupported(_) | EqualityValueProjection::Oversized { .. }
        )
    }

    /// Whether the first stored value of the property in `properties` equals
    /// the value, a missing property reading as null.
    fn admits(&self, properties: &[Property]) -> bool {
        properties
            .iter()
            .find(|property| property.name == self.property)
            .map_or(&PropertyValue::Null, |property| &property.value)
            .eq_value(&self.value)
    }
}

/// A check a range scan makes on each row's authoritative record, beside the
/// scanned property's own.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum ResidualCheck {
    /// A range on another property, which the scan may race.
    Range(ResidualRange),
    /// An equality on another property whose value no index holds.
    Equality(ResidualEquality),
}

/// What one row's authoritative record says of a range scan's checks.
#[derive(Debug, Clone, PartialEq, Eq)]
enum RecordCheck {
    /// The row belongs to the range and every residual check admits it.
    Admitted,
    /// The row fails a check.
    Rejected {
        /// The residual checks that are equalities the record fails, by
        /// position; none when the entry itself is stale.
        unequal: Vec<usize>,
    },
}

impl ResidualCheck {
    /// The property the check reads.
    fn property(&self) -> &str {
        match self {
            Self::Range(range) => &range.property,
            Self::Equality(equality) => &equality.property,
        }
    }

    /// Whether the record's decoded `properties` pass the check.
    fn admits(&self, properties: &[Property]) -> bool {
        match self {
            Self::Range(range) => range.admits(properties),
            Self::Equality(equality) => equality.admits(properties),
        }
    }
}

/// Whether an entity's authoritative `record`, `None` when it has none, still
/// carries `key_value` for the scanned index, matches `query`, and is admitted
/// by every `residual`, and which equalities reject it when it is not.
///
/// The one record answers all of them: only the label, the scanned property
/// and the residual properties are decoded.
fn authoritative_range_matches(
    definition: &ValidatedSecondaryIndexDefinition,
    record: Option<&Bytes>,
    direction: StorageRangeIndexDirection,
    key_value: &CanonicalRangeValue,
    query: Option<&SecondaryRangeQuery>,
    residual: &[ResidualCheck],
    progress: &dyn ExactRangeScanProgress,
) -> Result<RecordCheck> {
    const STALE: RecordCheck = RecordCheck::Rejected {
        unequal: Vec::new(),
    };
    let Some(record) = record else {
        return Ok(STALE);
    };
    progress.authoritative_decode();
    let properties = view::decode_selected(record, &mut view::Scratch::new(), |name| {
        name == "$label"
            || name == definition.property().as_str()
            || residual.iter().any(|residual| residual.property() == name)
    })?;
    if !properties_match_definition(definition, &properties) {
        return Ok(STALE);
    }
    let Some(property) = properties
        .iter()
        .find(|property| property.name == definition.property().as_str())
    else {
        return Ok(STALE);
    };
    let RangeValueProjection::Indexed(authoritative) =
        project_range_value(&property.value, direction)
    else {
        return Ok(STALE);
    };
    if &authoritative != key_value {
        return Ok(STALE);
    }
    let unequal = residual
        .iter()
        .enumerate()
        .filter(|(_, residual)| {
            matches!(residual, ResidualCheck::Equality(_)) && !residual.admits(&properties)
        })
        .map(|(position, _)| position)
        .collect::<Vec<_>>();
    let admitted = unequal.is_empty()
        && query.is_none_or(|query| secondary_range_query_matches(query, &property.value))
        && residual.iter().all(|residual| residual.admits(&properties));
    Ok(if admitted {
        RecordCheck::Admitted
    } else {
        RecordCheck::Rejected { unequal }
    })
}

fn definition_lane(definition: &ValidatedSecondaryIndexDefinition) -> SecondaryEntryLane {
    match definition {
        ValidatedSecondaryIndexDefinition::NodeEquality { unique: false, .. } => {
            SecondaryEntryLane::NodeEquality
        }
        ValidatedSecondaryIndexDefinition::NodeEquality { unique: true, .. } => {
            SecondaryEntryLane::NodeUniqueEquality
        }
        ValidatedSecondaryIndexDefinition::NodeRange {
            direction: RangeIndexDirection::Asc,
            ..
        } => SecondaryEntryLane::NodeRangeAscending,
        ValidatedSecondaryIndexDefinition::NodeRange {
            direction: RangeIndexDirection::Desc,
            ..
        } => SecondaryEntryLane::NodeRangeDescending,
        ValidatedSecondaryIndexDefinition::EdgeEquality { unique: false, .. } => {
            SecondaryEntryLane::EdgeEquality
        }
        ValidatedSecondaryIndexDefinition::EdgeEquality { unique: true, .. } => {
            SecondaryEntryLane::EdgeUniqueEquality
        }
        ValidatedSecondaryIndexDefinition::EdgeRange {
            direction: RangeIndexDirection::Asc,
            ..
        } => SecondaryEntryLane::EdgeRangeAscending,
        ValidatedSecondaryIndexDefinition::EdgeRange {
            direction: RangeIndexDirection::Desc,
            ..
        } => SecondaryEntryLane::EdgeRangeDescending,
    }
}

pub(crate) fn definition_uses_equality_bitmap(
    definition: &ValidatedSecondaryIndexDefinition,
) -> bool {
    matches!(
        definition,
        ValidatedSecondaryIndexDefinition::NodeEquality { unique: false, .. }
            | ValidatedSecondaryIndexDefinition::EdgeEquality { unique: false, .. }
    )
}

fn secondary_entry_key(
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    definition: &ValidatedSecondaryIndexDefinition,
    value: CanonicalSecondaryValue,
    entity_id: IndexEntityId,
) -> Result<Bytes> {
    Ok(
        prepare_secondary_entry_key(scope, index_id, generation, definition, value, entity_id)?
            .to_bytes(),
    )
}

/// Construct a validated typed key before allocating its serialized frame.
fn prepare_secondary_entry_key(
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    definition: &ValidatedSecondaryIndexDefinition,
    value: CanonicalSecondaryValue,
    entity_id: IndexEntityId,
) -> Result<IndexKey> {
    if definition_uses_equality_bitmap(definition) {
        let CanonicalSecondaryValue::Equality(value) = value else {
            return Err(corruption(
                "non-unique equality definition received a range value",
            ));
        };
        let key = SecondaryEqualityBitmapKey::try_new(
            index_id,
            generation,
            definition.element_kind(),
            value,
        )?;
        return Ok(IndexKey::Data {
            scope,
            kind: ScopedKey::SecondaryEqualityBitmap(key),
        });
    }
    let lane = definition_lane(definition);
    let key = SecondaryEntryKey::try_new(
        index_id,
        generation,
        lane,
        value,
        (!lane.is_unique()).then_some(entity_id),
    )?;
    Ok(IndexKey::Data {
        scope,
        kind: ScopedKey::SecondaryEntry(key),
    })
}

#[cfg(test)]
pub(crate) fn equality_bitmap_key_for_test(handle: &ActiveIndexHandle, value: &str) -> Bytes {
    let definition = handle
        .secondary_definition()
        .expect("an equality bitmap fixture requires a secondary handle");
    assert!(
        definition_uses_equality_bitmap(definition),
        "an equality bitmap fixture requires a non-unique equality definition"
    );
    secondary_entry_key(
        handle.scope(),
        handle.index_id(),
        handle.generation(),
        definition,
        CanonicalSecondaryValue::equality_string(value),
        IndexEntityId::initial(),
    )
    .expect("an equality bitmap fixture key validates")
}

fn decode_secondary_entry_value(
    index_id: IndexId,
    generation: IndexGenerationId,
    lane: SecondaryEntryLane,
    bytes: &[u8],
) -> Result<IndexEntityId> {
    let value = decode_secondary_entry(lane, bytes)?;
    if value.index_id != index_id || value.generation != generation || value.lane != lane {
        return Err(corruption("secondary entry key/value ownership mismatch"));
    }
    Ok(value.entity_id)
}

fn decode_delta(
    scope: DataScope,
    key: &[u8],
    value: &[u8],
) -> Result<(IndexEntity, CoalescedBuildDeltaValue)> {
    let IndexKey::Data {
        kind: ScopedKey::BuildDelta(key),
        ..
    } = IndexKey::parse_from_slice(scope, key)?
    else {
        return Err(corruption("build-delta prefix yielded another key kind"));
    };
    let value = decode_build_delta(value)?;
    if key.index_id != value.index_id
        || key.generation != value.generation
        || key.entity.kind != value.entity_kind
        || key.entity.id != value.entity_id
    {
        return Err(corruption("build-delta key/value mismatch"));
    }
    Ok((key.entity, value))
}

fn decode_applied(
    scope: DataScope,
    key: &[u8],
    value: &[u8],
) -> Result<(IndexEntity, AppliedEntityStateValue)> {
    let IndexKey::Data {
        kind: ScopedKey::AppliedState(key),
        ..
    } = IndexKey::parse_from_slice(scope, key)?
    else {
        return Err(corruption("applied-state prefix yielded another key kind"));
    };
    let value = decode_applied_state(value)?;
    if key.index_id != value.index_id
        || key.generation != value.generation
        || key.entity.kind != value.entity_kind
        || key.entity.id != value.entity_id
    {
        return Err(corruption("applied-state key/value mismatch"));
    }
    Ok((key.entity, value))
}

/// The label and indexed property of `entity`'s authoritative row, in stored
/// order; every other property is left undecoded.
async fn read_authoritative_properties(
    reader: &(impl DbReadOps + Sync),
    scope: DataScope,
    definition: &ValidatedSecondaryIndexDefinition,
    entity: IndexEntity,
) -> Result<Option<Vec<Property>>> {
    reader
        .get(authoritative_property_key(scope, entity))
        .await?
        .map(|bytes| {
            decode_indexed_source(definition, &bytes, &mut view::Scratch::new())
                .map_err(HelixDbError::from)
        })
        .transpose()
}

pub(crate) fn authoritative_property_key(scope: DataScope, entity: IndexEntity) -> Bytes {
    match entity.kind {
        IndexElementKind::Node => DataKey::Data {
            scope,
            kind: DataKeyKind::NodeProperty(NodePropertyKey::new(entity.id.get())),
        }
        .to_bytes(),
        IndexElementKind::Edge => DataKey::Data {
            scope,
            kind: DataKeyKind::EdgePropertyById(EdgePropertyByIdKey::new(entity.id.get())),
        }
        .to_bytes(),
    }
}

async fn load_operation_index(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    operation: &IndexOperationRecord,
) -> Result<IndexRecordV2> {
    let key = scoped_index_key(scope, ScopedKey::index_record(operation.identity().clone()));
    let Some(value) = transaction.get(key).await? else {
        return Err(corruption("secondary operation has no canonical index"));
    };
    let record = decode_index_record(&value)?;
    if record.index_id() != operation.index_id()
        || record.identity() != operation.identity()
        || record.revision() != operation.index_record_revision()
        || record.state().generation() != operation.generation()
    {
        return Err(corruption("secondary operation/canonical record mismatch"));
    }
    Ok(record)
}

#[cfg(test)]
async fn generation_has_rows(
    transaction: &impl crate::transaction::Mutation,
    scope: DataScope,
    kind: RecordKind,
    index_id: IndexId,
    generation: IndexGenerationId,
) -> Result<bool> {
    let prefix = generation_prefix(scope, kind, index_id, generation);
    let mut rows = transaction.scan_prefix(prefix, ..).await?;
    Ok(rows.next().await?.is_some())
}

pub(crate) fn source_prefix(scope: DataScope, kind: IndexElementKind) -> Bytes {
    let prefix = match kind {
        IndexElementKind::Node => KeyPrefix::NodeProperty,
        IndexElementKind::Edge => KeyPrefix::EdgePropertyById,
    };
    DataKey::data_prefix(scope, Bytes::copy_from_slice(prefix.as_slice()))
}

pub(crate) fn source_entity(
    scope: DataScope,
    expected: IndexElementKind,
    key: &[u8],
) -> Result<Option<IndexEntityId>> {
    let parsed = DataKey::parse_from_slice(scope, key)?;
    Ok(match (expected, parsed) {
        (
            IndexElementKind::Node,
            DataKey::Data {
                kind: DataKeyKind::NodeProperty(key),
                ..
            },
        ) => Some(IndexEntityId::new(key.node_id())),
        (
            IndexElementKind::Edge,
            DataKey::Data {
                kind: DataKeyKind::EdgePropertyById(key),
                ..
            },
        ) => Some(IndexEntityId::new(key.edge_id())),
        (IndexElementKind::Edge, DataKey::Data { .. }) => None,
        (IndexElementKind::Node, DataKey::Data { .. }) | (_, DataKey::Global { .. }) => {
            return Err(corruption(
                "secondary source prefix yielded another key kind",
            ));
        }
    })
}

fn generation_prefix(
    scope: DataScope,
    kind: RecordKind,
    index_id: IndexId,
    generation: IndexGenerationId,
) -> Bytes {
    IndexKey::data_prefix(
        scope,
        ScopedKey::generation_prefix(kind, index_id, generation),
    )
}

fn cursor_suffix(prefix: &Bytes, cursor: Option<&IndexCursor>) -> Result<Option<Bytes>> {
    let Some(cursor) = cursor else {
        return Ok(None);
    };
    let Some(suffix) = cursor.as_bytes().strip_prefix(prefix.as_ref()) else {
        return Err(corruption(
            "secondary cursor is outside its exact scan prefix",
        ));
    };
    Ok(Some(Bytes::copy_from_slice(suffix)))
}

fn scoped_index_key(scope: DataScope, key: ScopedKey) -> Bytes {
    IndexKey::Data { scope, kind: key }.to_bytes()
}

fn progressed_build(stage: SecondaryBuildStage) -> IndexOperationStepResult {
    IndexOperationStepResult::Progressed(IndexOperationProgress::SecondaryBuild(
        SecondaryBuildProgress::Constructing(stage),
    ))
}

fn checked_add(left: u64, right: u64, name: &'static str) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| corruption(&format!("secondary {name} overflowed")))
}

fn corruption(message: &str) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(message.to_string())
}

fn operation_error(error: crate::index_lifecycle::IndexOperationModelError) -> HelixDbError {
    HelixDbError::InvariantViolation(error.to_string())
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use slatedb::object_store::memory::InMemory;
    use slatedb::{ByteRangeBounds, Db, DbIterator, DbReadOps, IsolationLevel, KeyValue};

    use super::*;

    use crate::config::{
        SearchIndexBackfillLimits, SecondaryIndexDefinition, VectorIndexDefinition,
    };
    use crate::encoding::v2::values::encode_index_record;
    use crate::encoding::v2::values::property::{decode_properties, encode_properties};
    use crate::index_lifecycle::lifecycle::{
        create_index_operation, drop_index_operation, InitialBuildProgress,
    };
    use crate::index_lifecycle::outbox::{
        claim_operation, execute_claimed_step, observe_operation_pointer, read_operation,
        ClaimPermission, CommittedOperationStep, OperationPointerObservation,
    };
    use crate::index_lifecycle::{
        ClaimSequence, DroppedGenerationValue, IndexDdlReceipt, IndexOperationExecutionState,
        IndexOperationId, IndexOperationKind, IndexRevision, IndexStateTransition,
        PhysicalGeneration, VectorGenerationDescriptor, VectorPhysicalIndexId,
        VectorPhysicalLayout, WriterEpoch,
    };
    use crate::migrations::startup::bootstrap_writer;

    /// Builds that read their label's rows through its bitmap.
    #[path = "label_source_tests.rs"]
    mod label_source_tests;

    const NOW_MILLIS: u64 = 1;

    pub(super) async fn test_db(name: &str) -> Db {
        let db = Db::builder(name, Arc::new(InMemory::new()))
            .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
            .with_settings(slatedb::Settings {
                flush_interval: Some(std::time::Duration::from_millis(1)),
                ..slatedb::Settings::default()
            })
            .build()
            .await
            .expect("secondary test database opens");
        bootstrap_writer(&db)
            .await
            .expect("secondary test database bootstraps V2 metadata");
        db
    }

    fn validated(definition: SecondaryIndexDefinition) -> ValidatedDynamicIndexDefinition {
        ValidatedDynamicIndexDefinition::try_from(definition)
            .expect("test secondary definition validates")
    }

    /// Persists an Active record and projects its exact serving handle.
    pub(super) async fn active_read_handle(
        db: &Db,
        definition: SecondaryIndexDefinition,
    ) -> ActiveIndexHandle {
        let definition = validated(definition);
        let building = IndexRecordV2::building(
            IndexId::initial(),
            definition.clone(),
            IndexRevision::initial(),
            PhysicalGeneration::Secondary {
                generation: IndexGenerationId::initial(),
            },
            IndexOperationId::new_v4(),
        )
        .expect("secondary read fixture starts building");
        let active = building
            .transition(IndexStateTransition::Activate)
            .expect("secondary read fixture activates");
        db.put(
            scoped_index_key(
                DataScope::LegacyUnscoped,
                ScopedKey::index_record(definition.identity()),
            ),
            encode_index_record(&active),
        )
        .await
        .expect("secondary read fixture Active record persists");
        ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &active)
            .expect("secondary read fixture projects an Active handle")
    }

    pub(super) async fn active_vector_read_handle(db: &Db) -> ActiveIndexHandle {
        let definition = ValidatedDynamicIndexDefinition::try_from(
            VectorIndexDefinition::new_node(
                "User",
                "embedding",
                2,
                crate::vector_model::VectorDistanceMetric::Cosine,
            )
            .expect("vector fixture validates"),
        )
        .expect("validated vector fixture");
        let ValidatedDynamicIndexDefinition::Vector(vector) = &definition else {
            panic!("fixture is a vector definition")
        };
        let building = IndexRecordV2::building(
            IndexId::initial(),
            definition.clone(),
            IndexRevision::initial(),
            PhysicalGeneration::Vector {
                generation: IndexGenerationId::initial(),
                layout: VectorPhysicalLayout::Unpartitioned {
                    physical_index_id: VectorPhysicalIndexId::initial(),
                },
                descriptor: VectorGenerationDescriptor::for_definition(vector),
            },
            IndexOperationId::new_v4(),
        )
        .expect("vector read fixture starts building");
        let active = building
            .transition(IndexStateTransition::Activate)
            .expect("vector read fixture activates");
        db.put(
            scoped_index_key(
                DataScope::LegacyUnscoped,
                ScopedKey::index_record(definition.identity()),
            ),
            encode_index_record(&active),
        )
        .await
        .expect("vector read fixture Active record persists");
        ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &active)
            .expect("vector read fixture projects an Active handle")
    }

    struct ExactKeyScan<'a> {
        db: &'a Db,
        key: Bytes,
    }

    #[derive(Clone, Copy)]
    enum ExactReadFailure {
        Get,
        MultiGet,
        ShortMultiGet,
        Scan,
        Next,
    }

    struct FailingExactRead<'a> {
        db: &'a Db,
        failure: ExactReadFailure,
    }

    #[async_trait::async_trait]
    impl DbReadOps for FailingExactRead<'_> {
        async fn get_with_options<K: AsRef<[u8]> + Send>(
            &self,
            key: K,
            options: &slatedb::config::ReadOptions,
        ) -> std::result::Result<Option<Bytes>, slatedb::Error> {
            if matches!(self.failure, ExactReadFailure::Get) {
                return Err(slatedb::Error::unavailable(
                    "injected exact get failure".to_string(),
                ));
            }
            self.db.get_with_options(key, options).await
        }

        async fn multi_get_with_options<K>(
            &self,
            keys: &[K],
            options: &slatedb::config::ReadOptions,
        ) -> std::result::Result<Vec<Option<Bytes>>, slatedb::Error>
        where
            K: AsRef<[u8]> + Send + Sync,
        {
            if matches!(self.failure, ExactReadFailure::ShortMultiGet) {
                return Ok(Vec::new());
            }
            if matches!(self.failure, ExactReadFailure::MultiGet) {
                return Err(slatedb::Error::unavailable(
                    "injected exact multi-get failure".to_string(),
                ));
            }
            self.db.multi_get_with_options(keys, options).await
        }

        async fn get_key_value_with_options<K: AsRef<[u8]> + Send>(
            &self,
            key: K,
            options: &slatedb::config::ReadOptions,
        ) -> std::result::Result<Option<KeyValue>, slatedb::Error> {
            self.db.get_key_value_with_options(key, options).await
        }

        async fn scan_with_options<T>(
            &self,
            range: T,
            options: &slatedb::config::ScanOptions,
        ) -> std::result::Result<DbIterator, slatedb::Error>
        where
            T: ByteRangeBounds + Send,
        {
            if matches!(self.failure, ExactReadFailure::Scan) {
                return Err(slatedb::Error::unavailable(
                    "injected exact scan failure".to_string(),
                ));
            }
            let rows = self.db.scan_with_options(range, options).await?;
            if matches!(self.failure, ExactReadFailure::Next) {
                self.db.close().await?;
            }
            Ok(rows)
        }
    }

    #[tokio::test]
    async fn unique_batch_rejects_failed_and_truncated_multi_gets() {
        let db = test_db("unique-batch-storage-failures").await;
        let handle = active_read_handle(
            &db,
            crate::config::SecondaryIndexDefinition::node_unique_equality("Fixture", "key")
                .unwrap(),
        )
        .await;
        let values = [
            PropertyValue::String("first".into()),
            PropertyValue::String("second".into()),
        ];
        for failure in [ExactReadFailure::MultiGet, ExactReadFailure::ShortMultiGet] {
            assert!(lookup_active_unique_equality_batch(
                &FailingExactRead { db: &db, failure },
                &handle,
                &values
            )
            .await
            .is_err());
        }
        db.close().await.unwrap();
    }

    #[async_trait::async_trait]
    impl DbReadOps for ExactKeyScan<'_> {
        async fn get_with_options<K: AsRef<[u8]> + Send>(
            &self,
            key: K,
            options: &slatedb::config::ReadOptions,
        ) -> std::result::Result<Option<Bytes>, slatedb::Error> {
            self.db.get_with_options(key, options).await
        }

        async fn multi_get_with_options<K>(
            &self,
            keys: &[K],
            options: &slatedb::config::ReadOptions,
        ) -> std::result::Result<Vec<Option<Bytes>>, slatedb::Error>
        where
            K: AsRef<[u8]> + Send + Sync,
        {
            self.db.multi_get_with_options(keys, options).await
        }

        async fn get_key_value_with_options<K: AsRef<[u8]> + Send>(
            &self,
            key: K,
            options: &slatedb::config::ReadOptions,
        ) -> std::result::Result<Option<KeyValue>, slatedb::Error> {
            self.db.get_key_value_with_options(key, options).await
        }

        async fn scan_with_options<T>(
            &self,
            _range: T,
            options: &slatedb::config::ScanOptions,
        ) -> std::result::Result<DbIterator, slatedb::Error>
        where
            T: ByteRangeBounds + Send,
        {
            self.db
                .scan_with_options(self.key.clone()..=self.key.clone(), options)
                .await
        }
    }

    /// Persists one generation-qualified entry matching the fixture handle.
    pub(super) async fn put_read_entry(
        db: &Db,
        handle: &ActiveIndexHandle,
        value: &str,
        entity_id: u64,
    ) {
        let definition = handle
            .secondary_definition()
            .expect("secondary read fixture uses a secondary handle");
        let canonical = match definition {
            ValidatedSecondaryIndexDefinition::NodeEquality { .. }
            | ValidatedSecondaryIndexDefinition::EdgeEquality { .. } => {
                CanonicalSecondaryValue::equality_string(value)
            }
            ValidatedSecondaryIndexDefinition::NodeRange { direction, .. }
            | ValidatedSecondaryIndexDefinition::EdgeRange { direction, .. } => {
                let direction = match direction {
                    RangeIndexDirection::Asc => StorageRangeIndexDirection::Asc,
                    RangeIndexDirection::Desc => StorageRangeIndexDirection::Desc,
                };
                CanonicalSecondaryValue::range_string(direction, value)
            }
        };
        let entity_id = IndexEntityId::new(entity_id);
        let lane = definition_lane(definition);
        let key = secondary_entry_key(
            handle.scope(),
            handle.index_id(),
            handle.generation(),
            definition,
            canonical,
            entity_id,
        )
        .expect("secondary read fixture key validates");
        let encoded = if definition_uses_equality_bitmap(definition) {
            let mut ids = db
                .get(&key)
                .await
                .expect("secondary read fixture bitmap is readable")
                .map(|bytes| {
                    SecondaryEqualityBitmapValue::decode(&bytes)
                        .expect("secondary read fixture bitmap decodes")
                        .into_ids()
                })
                .unwrap_or_default();
            ids.insert(entity_id.get());
            SecondaryEqualityBitmapValue::new(ids).encode()
        } else {
            encode_secondary_entry(&SecondaryEntryValue {
                index_id: handle.index_id(),
                generation: handle.generation(),
                lane,
                entity_id,
            })
        };
        db.put(key, encoded)
            .await
            .expect("secondary read fixture entry persists");
        db.put(
            authoritative_property_key(
                handle.scope(),
                IndexEntity {
                    kind: definition.element_kind(),
                    id: entity_id,
                },
            ),
            encode_properties(&[
                Property::string("$label", definition.label().as_str()),
                Property::string(definition.property().as_str(), value),
            ]),
        )
        .await
        .expect("secondary read fixture authoritative row persists");
    }

    #[tokio::test]
    async fn foreground_unique_batch_preserves_release_then_claim_order() {
        let db = test_db("secondary-foreground-unique-overlay").await;
        let scope = DataScope::LegacyUnscoped;
        let ValidatedDynamicIndexDefinition::Secondary(definition) = validated(
            SecondaryIndexDefinition::node_unique_equality("User", "email")
                .expect("unique fixture validates"),
        ) else {
            panic!("fixture is secondary")
        };
        let mutations = SecondaryMutationSet {
            targets: vec![SecondaryMutationTarget {
                index_id: IndexId::initial(),
                generation: IndexGenerationId::initial(),
                definition,
                mode: SecondaryMutationMode::MaintainActive,
            }],
        };
        let routes = super::super::mutation_catalog::RoutedMutationTargets::Owned(vec![
            super::super::mutation_catalog::MutationRouteTarget::Secondary(0),
        ]);
        let properties = |email: &str| {
            super::super::graph_mutation::CanonicalPropertyRow::new(vec![
                Property::string("$label", "User"),
                Property::string("email", email),
            ])
        };
        let transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("foreground unique transaction opens");
        let mut runtime = SecondaryMutationRuntime::default();
        runtime
            .collect(
                scope,
                &mutations,
                &routes,
                &super::super::graph_mutation::GraphMutationTransition::create(
                    scope,
                    super::super::graph_mutation::GraphEntity::node(1),
                    properties("released@example.com"),
                ),
            )
            .expect("initial claim collects");
        runtime
            .flush(&transaction, &mutations)
            .await
            .expect("initial claim stages");

        let super::super::graph_mutation::PropertyEditOutcome::Changed(release) =
            super::super::graph_mutation::GraphMutationTransition::edit(
                scope,
                super::super::graph_mutation::GraphEntity::node(1),
                properties("released@example.com"),
                super::super::graph_mutation::PropertyEdit::set(Property::string(
                    "email",
                    "replacement@example.com",
                )),
            )
        else {
            panic!("release fixture changes")
        };
        runtime
            .collect(scope, &mutations, &routes, &release)
            .expect("release collects");
        runtime
            .collect(
                scope,
                &mutations,
                &routes,
                &super::super::graph_mutation::GraphMutationTransition::create(
                    scope,
                    super::super::graph_mutation::GraphEntity::node(2),
                    properties("released@example.com"),
                ),
            )
            .expect("later claim collects");
        runtime
            .flush(&transaction, &mutations)
            .await
            .expect("a release, then a claim of its key, succeeds");

        runtime
            .collect(
                scope,
                &mutations,
                &routes,
                &super::super::graph_mutation::GraphMutationTransition::create(
                    scope,
                    super::super::graph_mutation::GraphEntity::node(3),
                    properties("released@example.com"),
                ),
            )
            .expect("conflicting claim collects");
        assert!(matches!(
            runtime.flush(&transaction, &mutations).await,
            Err(HelixDbError::UniqueConstraintViolation {
                element: helix_planner::catalog::ElementKind::Node,
                existing_id: 2,
                attempted_id: 3,
                ..
            })
        ));
        transaction.rollback();
        db.close().await.expect("unique overlay fixture closes");
    }

    #[tokio::test]
    async fn active_equality_serving_covers_non_unique_unique_and_edge_lanes() {
        for (database, definition) in [
            (
                "secondary-read-node-equality",
                SecondaryIndexDefinition::node_equality("User", "value").unwrap(),
            ),
            (
                "secondary-read-edge-equality",
                SecondaryIndexDefinition::edge_equality("FOLLOWS", "value").unwrap(),
            ),
        ] {
            let db = test_db(database).await;
            let handle = active_read_handle(&db, definition).await;
            put_read_entry(&db, &handle, "same", 9).await;
            put_read_entry(&db, &handle, "other", 4).await;
            put_read_entry(&db, &handle, "same", 2).await;

            assert_eq!(
                lookup_active_equality_generation(
                    &db,
                    &handle,
                    &PropertyValue::String("same".to_string()),
                )
                .await
                .expect("managed equality generation scans")
                .into_iter()
                .collect::<Vec<_>>(),
                vec![2, 9]
            );
            assert_eq!(
                lookup_active_equality_point_literal(
                    &db,
                    &handle,
                    &PropertyValue::String("same".to_string()),
                )
                .await
                .expect("exact managed equality point read succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
                vec![2, 9]
            );
            assert_eq!(
                lookup_active_equality_literal_batch(
                    &db,
                    &handle,
                    &[
                        PropertyValue::String("same".to_string()),
                        PropertyValue::String("other".to_string()),
                        PropertyValue::String("same".to_string()),
                    ],
                )
                .await
                .expect("exact literal batch preserves duplicate physical reads")
                .into_iter()
                .collect::<Vec<_>>(),
                vec![2, 4, 9]
            );
            assert!(lookup_active_equality_generation(
                &db,
                &handle,
                &PropertyValue::String("missing".to_string()),
            )
            .await
            .expect("missing equality value is empty")
            .is_empty());
            db.close().await.expect("equality read fixture closes");
        }

        for (database, definition) in [
            (
                "secondary-read-node-unique-equality",
                SecondaryIndexDefinition::node_unique_equality("User", "value").unwrap(),
            ),
            (
                "secondary-read-edge-unique-equality",
                SecondaryIndexDefinition::edge_unique_equality("FOLLOWS", "value").unwrap(),
            ),
        ] {
            let db = test_db(database).await;
            let handle = active_read_handle(&db, definition).await;
            put_read_entry(&db, &handle, "only", 7).await;
            assert_eq!(
                lookup_active_equality_generation(
                    &db,
                    &handle,
                    &PropertyValue::String("only".to_string()),
                )
                .await
                .expect("managed unique equality point-loads")
                .into_iter()
                .collect::<Vec<_>>(),
                vec![7]
            );
            assert_eq!(
                lookup_active_equality_point_literal(
                    &db,
                    &handle,
                    &PropertyValue::String("only".to_string()),
                )
                .await
                .expect("exact unique owner point read succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
                vec![7]
            );
            assert!(lookup_active_equality_point_literal(
                &db,
                &handle,
                &PropertyValue::String("missing".to_string()),
            )
            .await
            .expect("missing exact unique owner is empty")
            .is_empty());
            db.close()
                .await
                .expect("unique equality read fixture closes");
        }
    }

    #[tokio::test]
    async fn active_range_serving_covers_node_edge_ascending_descending_and_prefix_values() {
        for (database, definition, expected_all, expected_gt) in [
            (
                "secondary-read-node-range-asc",
                SecondaryIndexDefinition::node_range("User", "value").unwrap(),
                vec![10, 20, 30],
                vec![20, 30],
            ),
            (
                "secondary-read-node-range-desc",
                SecondaryIndexDefinition::node_range_desc("User", "value").unwrap(),
                vec![30, 20, 10],
                vec![30, 20],
            ),
            (
                "secondary-read-edge-range-asc",
                SecondaryIndexDefinition::edge_range("FOLLOWS", "value").unwrap(),
                vec![10, 20, 30],
                vec![20, 30],
            ),
            (
                "secondary-read-edge-range-desc",
                SecondaryIndexDefinition::edge_range_desc("FOLLOWS", "value").unwrap(),
                vec![30, 20, 10],
                vec![30, 20],
            ),
        ] {
            let db = test_db(database).await;
            let handle = active_read_handle(&db, definition).await;
            put_read_entry(&db, &handle, "a", 10).await;
            put_read_entry(&db, &handle, "aa", 20).await;
            put_read_entry(&db, &handle, "b", 30).await;

            assert_eq!(
                scan_active_range_generation(&db, &handle, None, None)
                    .await
                    .expect("managed all-range scan succeeds"),
                expected_all
            );
            assert_eq!(
                scan_active_range_generation_with_membership(&db, &handle, None, None, &[])
                    .await
                    .expect("exact range without membership succeeds"),
                expected_all
            );
            assert_eq!(
                scan_active_range_generation_with_membership(
                    &db,
                    &handle,
                    Some(&SecondaryRangeQuery::Lower {
                        value: PropertyValue::String("a".to_string()),
                        inclusive: false,
                    }),
                    None,
                    &[],
                )
                .await
                .expect("exact bounded range succeeds"),
                expected_gt
            );
            let membership = roaring::RoaringTreemap::from_iter([20, 30]);
            let second_filter = roaring::RoaringTreemap::from_iter([10, 20]);
            assert_eq!(
                scan_active_range_generation_with_membership(
                    &db,
                    &handle,
                    None,
                    None,
                    &[&membership, &second_filter],
                )
                .await
                .expect("exact range applies membership in encoded order"),
                vec![20]
            );
            assert_eq!(
                count_active_range_generation_with_membership(
                    &db,
                    &handle,
                    None,
                    None,
                    &[],
                    &exact::UnobservedRangeScan
                )
                .await
                .expect("exact range count succeeds without owner materialization"),
                expected_all.len()
            );
            assert_eq!(
                count_active_range_generation_with_membership(
                    &db,
                    &handle,
                    None,
                    None,
                    &[&membership, &second_filter],
                    &exact::UnobservedRangeScan,
                )
                .await
                .expect("exact range count applies membership in encoded order"),
                1
            );
            assert_eq!(
                count_active_range_generation_with_membership(
                    &db,
                    &handle,
                    None,
                    Some(0),
                    &[],
                    &exact::UnobservedRangeScan
                )
                .await
                .expect("zero accepted-match threshold performs an empty count"),
                0
            );
            assert_eq!(
                count_active_range_generation_with_membership(
                    &db,
                    &handle,
                    None,
                    Some(2),
                    &[],
                    &exact::UnobservedRangeScan
                )
                .await
                .expect("bounded exact range count stops at its threshold"),
                expected_all.len().min(2)
            );
            assert_eq!(
                scan_active_range_generation(
                    &db,
                    &handle,
                    Some(&SecondaryRangeQuery::Lower {
                        value: PropertyValue::String("a".to_string()),
                        inclusive: false,
                    }),
                    None,
                )
                .await
                .expect("exclusive prefix lower bound filters exact value"),
                expected_gt
            );
            assert_eq!(
                scan_active_range_generation(
                    &db,
                    &handle,
                    Some(&SecondaryRangeQuery::Between {
                        lower: PropertyValue::String("a".to_string()),
                        lower_inclusive: false,
                        upper: PropertyValue::String("b".to_string()),
                        upper_inclusive: false,
                    }),
                    None,
                )
                .await
                .expect("exclusive between scan filters both endpoints"),
                vec![20]
            );
            assert_eq!(
                scan_active_range_generation(&db, &handle, None, Some(1))
                    .await
                    .expect("managed range limit is pushed into iteration"),
                expected_all.iter().copied().take(1).collect::<Vec<_>>()
            );
            assert_eq!(
                scan_active_range_generation_with_membership(&db, &handle, None, Some(1), &[])
                    .await
                    .expect("exact range stops at its accepted-match threshold"),
                expected_all.iter().copied().take(1).collect::<Vec<_>>()
            );
            assert!(scan_active_range_generation(
                &db,
                &handle,
                Some(&SecondaryRangeQuery::Between {
                    lower: PropertyValue::String("b".to_string()),
                    lower_inclusive: true,
                    upper: PropertyValue::String("a".to_string()),
                    upper_inclusive: true,
                }),
                None,
            )
            .await
            .expect("reversed between bounds are empty")
            .is_empty());
            assert!(scan_active_range_generation_with_membership(
                &db,
                &handle,
                Some(&SecondaryRangeQuery::Between {
                    lower: PropertyValue::String("b".to_string()),
                    lower_inclusive: true,
                    upper: PropertyValue::String("a".to_string()),
                    upper_inclusive: true,
                }),
                None,
                &[],
            )
            .await
            .expect("exact reversed between bounds are empty")
            .is_empty());
            db.close().await.expect("range read fixture closes");
        }
    }

    #[tokio::test]
    async fn active_secondary_serving_rejects_malformed_bitmap_values() {
        let db = test_db("secondary-read-owner-mismatch").await;
        let handle = active_read_handle(
            &db,
            SecondaryIndexDefinition::node_equality("User", "value").unwrap(),
        )
        .await;
        put_read_entry(&db, &handle, "same", 4).await;
        let definition = handle.secondary_definition().unwrap();
        db.put(
            secondary_entry_key(
                handle.scope(),
                handle.index_id(),
                handle.generation(),
                definition,
                CanonicalSecondaryValue::equality_string("same"),
                IndexEntityId::new(4),
            )
            .unwrap(),
            Bytes::from_static(b"not a portable bitmap"),
        )
        .await
        .unwrap();

        assert!(matches!(
            lookup_active_equality_generation(
                &db,
                &handle,
                &PropertyValue::String("same".to_string()),
            )
            .await,
            Err(HelixDbError::Encoding(
                crate::encoding::error::EncodingError::Io(_)
            ))
        ));
        assert!(matches!(
            lookup_active_equality_point_literal(
                &db,
                &handle,
                &PropertyValue::String("same".to_string()),
            )
            .await,
            Err(HelixDbError::Encoding(
                crate::encoding::error::EncodingError::Io(_)
            ))
        ));
        assert!(matches!(
            lookup_active_equality_literal_batch(
                &db,
                &handle,
                &[
                    PropertyValue::String("same".to_string()),
                    PropertyValue::String("same".to_string()),
                ],
            )
            .await,
            Err(HelixDbError::Encoding(
                crate::encoding::error::EncodingError::Io(_)
            ))
        ));
        db.close().await.expect("owner mismatch fixture closes");
    }

    #[tokio::test]
    async fn exact_secondary_primitives_reject_cross_family_and_unindexed_inputs() {
        let db = test_db("secondary-exact-primitive-contract-errors").await;
        let equality = active_read_handle(
            &db,
            SecondaryIndexDefinition::node_equality("User", "value").unwrap(),
        )
        .await;
        let unique = active_read_handle(
            &db,
            SecondaryIndexDefinition::node_unique_equality("User", "email").unwrap(),
        )
        .await;
        let edge_unique = active_read_handle(
            &db,
            SecondaryIndexDefinition::edge_unique_equality("FOLLOWS", "email").unwrap(),
        )
        .await;
        let range = active_read_handle(
            &db,
            SecondaryIndexDefinition::node_range("User", "rank").unwrap(),
        )
        .await;
        let vector = active_vector_read_handle(&db).await;

        for value in [PropertyValue::Null, PropertyValue::F64(f64::NAN)] {
            assert!(matches!(
                lookup_active_equality_point_literal(&db, &equality, &value).await,
                Err(HelixDbError::IndexCatalogCorruption(message))
                    if message.contains("non-indexed value")
            ));
        }
        assert!(matches!(
            lookup_active_equality_point_literal(
                &db,
                &range,
                &PropertyValue::String("a".to_string()),
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("range definition")
        ));
        assert!(matches!(
            lookup_active_equality_literal_batch(
                &db,
                &equality,
                &[PropertyValue::String("only".to_string())],
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("fewer than two")
        ));
        // Unique lanes hold one owner per key, never a bitmap, on either kind.
        for unique in [&unique, &edge_unique] {
            assert!(matches!(
                lookup_active_equality_literal_batch(
                    &db,
                    unique,
                    &[
                        PropertyValue::String("a".to_string()),
                        PropertyValue::String("b".to_string()),
                    ],
                )
                .await,
                Err(HelixDbError::IndexCatalogCorruption(message))
                    if message.contains("non-bitmap definition")
            ));
        }
        assert!(matches!(
            lookup_active_equality_literal_batch(
                &db,
                &equality,
                &[
                    PropertyValue::String("a".to_string()),
                    PropertyValue::Null,
                ],
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("non-indexed value")
        ));
        assert!(matches!(
            scan_active_range_generation_with_membership(&db, &equality, None, None, &[]).await,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("equality definition")
        ));
        for result in [
            lookup_active_equality_point_literal(
                &db,
                &vector,
                &PropertyValue::String("value".to_string()),
            )
            .await,
            lookup_active_equality_literal_batch(
                &db,
                &vector,
                &[
                    PropertyValue::String("a".to_string()),
                    PropertyValue::String("b".to_string()),
                ],
            )
            .await,
        ] {
            assert!(matches!(
                result,
                Err(HelixDbError::IndexCatalogCorruption(message))
                    if message.contains("non-secondary Active handle")
            ));
        }
        assert!(matches!(
            scan_active_range_generation_with_membership(&db, &vector, None, None, &[]).await,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("non-secondary Active handle")
        ));
        let oversized = PropertyValue::Bytes(vec![0; 1_100_000]);
        let oversized_error = lookup_active_equality_point_literal(&db, &equality, &oversized)
            .await
            .unwrap_err();
        assert!(matches!(
            oversized_error,
            HelixDbError::SecondaryIndexValue(SecondaryIndexValueError::EncodedKeyTooLarge { .. })
        ));
        // A bound no range lane can order against is an empty range.
        assert_eq!(
            scan_active_range_generation_with_membership(
                &db,
                &range,
                Some(&SecondaryRangeQuery::Lower {
                    value: PropertyValue::Array(vec![PropertyValue::I64(1)]),
                    inclusive: true,
                }),
                None,
                &[],
            )
            .await
            .unwrap(),
            Vec::<u64>::new()
        );

        db.close()
            .await
            .expect("exact primitive contract fixture closes");
    }

    #[tokio::test]
    async fn exact_secondary_primitives_propagate_every_storage_boundary_failure() {
        let db = test_db("secondary-exact-storage-errors").await;
        let equality = active_read_handle(
            &db,
            SecondaryIndexDefinition::node_equality("User", "value").unwrap(),
        )
        .await;
        let get_failure = FailingExactRead {
            db: &db,
            failure: ExactReadFailure::Get,
        };
        assert!(lookup_active_equality_point_literal(
            &get_failure,
            &equality,
            &PropertyValue::String("same".to_string()),
        )
        .await
        .is_err());
        let multi_get_failure = FailingExactRead {
            db: &db,
            failure: ExactReadFailure::MultiGet,
        };
        assert!(lookup_active_equality_literal_batch(
            &multi_get_failure,
            &equality,
            &[
                PropertyValue::String("same".to_string()),
                PropertyValue::String("other".to_string()),
            ],
        )
        .await
        .is_err());

        for definition in [
            SecondaryIndexDefinition::node_unique_equality("User", "email").unwrap(),
            SecondaryIndexDefinition::edge_unique_equality("FOLLOWS", "email").unwrap(),
        ] {
            let unique = active_read_handle(&db, definition).await;
            let unique_definition = unique.secondary_definition().unwrap();
            db.put(
                secondary_entry_key(
                    unique.scope(),
                    unique.index_id(),
                    unique.generation(),
                    unique_definition,
                    CanonicalSecondaryValue::equality_string("broken@example.com"),
                    IndexEntityId::initial(),
                )
                .unwrap(),
                Bytes::from_static(b"malformed unique owner"),
            )
            .await
            .unwrap();
            assert!(lookup_active_equality_point_literal(
                &db,
                &unique,
                &PropertyValue::String("broken@example.com".to_string()),
            )
            .await
            .is_err());
        }

        let range = active_read_handle(
            &db,
            SecondaryIndexDefinition::node_range("User", "rank").unwrap(),
        )
        .await;
        let scan_failure = FailingExactRead {
            db: &db,
            failure: ExactReadFailure::Scan,
        };
        assert!(scan_active_range_generation_with_membership(
            &scan_failure,
            &range,
            None,
            None,
            &[],
        )
        .await
        .is_err());
        let malformed_key = Bytes::from_static(b"not-an-index-key");
        db.put(&malformed_key, Bytes::from_static(b"ignored"))
            .await
            .unwrap();
        assert!(scan_active_range_generation_with_membership(
            &ExactKeyScan {
                db: &db,
                key: malformed_key,
            },
            &range,
            None,
            None,
            &[],
        )
        .await
        .is_err());
        db.close().await.unwrap();

        let next_db = test_db("secondary-exact-next-error").await;
        let next_range = active_read_handle(
            &next_db,
            SecondaryIndexDefinition::node_range("User", "rank").unwrap(),
        )
        .await;
        put_read_entry(&next_db, &next_range, "a", 1).await;
        let next_failure = FailingExactRead {
            db: &next_db,
            failure: ExactReadFailure::Next,
        };
        assert!(scan_active_range_generation_with_membership(
            &next_failure,
            &next_range,
            None,
            None,
            &[],
        )
        .await
        .is_err());
    }

    #[tokio::test]
    async fn exact_range_scan_rejects_adversarial_rows_and_stale_authority() {
        let db = test_db("secondary-exact-adversarial-range-rows").await;
        let handle = active_read_handle(
            &db,
            SecondaryIndexDefinition::node_range("User", "rank").unwrap(),
        )
        .await;
        let other_kind = scoped_index_key(
            handle.scope(),
            ScopedKey::index_record(handle.identity().clone()),
        );
        db.put(&other_kind, Bytes::from_static(b"ignored"))
            .await
            .unwrap();
        assert!(matches!(
            scan_active_range_generation_with_membership(
                &ExactKeyScan {
                    db: &db,
                    key: other_kind,
                },
                &handle,
                None,
                None,
                &[],
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("another key kind")
        ));

        let definition = handle.secondary_definition().unwrap();
        let escaped_key = secondary_entry_key(
            handle.scope(),
            handle.index_id().checked_next().unwrap(),
            handle.generation(),
            definition,
            CanonicalSecondaryValue::range_string(StorageRangeIndexDirection::Asc, "a"),
            IndexEntityId::new(1),
        )
        .unwrap();
        db.put(
            &escaped_key,
            encode_secondary_entry(&SecondaryEntryValue {
                index_id: handle.index_id().checked_next().unwrap(),
                generation: handle.generation(),
                lane: definition_lane(definition),
                entity_id: IndexEntityId::new(1),
            }),
        )
        .await
        .unwrap();
        assert!(matches!(
            scan_active_range_generation_with_membership(
                &ExactKeyScan {
                    db: &db,
                    key: escaped_key,
                },
                &handle,
                None,
                None,
                &[],
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("escaped its exact serving prefix")
        ));
        let generation_key = secondary_entry_key(
            handle.scope(),
            handle.index_id(),
            handle.generation().checked_next().unwrap(),
            definition,
            CanonicalSecondaryValue::range_string(StorageRangeIndexDirection::Asc, "a"),
            IndexEntityId::new(2),
        )
        .unwrap();
        db.put(
            &generation_key,
            encode_secondary_entry(&SecondaryEntryValue {
                index_id: handle.index_id(),
                generation: handle.generation().checked_next().unwrap(),
                lane: definition_lane(definition),
                entity_id: IndexEntityId::new(2),
            }),
        )
        .await
        .unwrap();
        let equality_key = scoped_index_key(
            handle.scope(),
            ScopedKey::SecondaryEntry(
                SecondaryEntryKey::try_new(
                    handle.index_id(),
                    handle.generation(),
                    SecondaryEntryLane::NodeEquality,
                    CanonicalSecondaryValue::equality_string("a"),
                    Some(IndexEntityId::new(3)),
                )
                .unwrap(),
            ),
        );
        db.put(
            &equality_key,
            encode_secondary_entry(&SecondaryEntryValue {
                index_id: handle.index_id(),
                generation: handle.generation(),
                lane: SecondaryEntryLane::NodeEquality,
                entity_id: IndexEntityId::new(3),
            }),
        )
        .await
        .unwrap();
        for key in [generation_key, equality_key] {
            assert!(matches!(
                scan_active_range_generation_with_membership(
                    &ExactKeyScan { db: &db, key },
                    &handle,
                    None,
                    None,
                    &[],
                )
                .await,
                Err(HelixDbError::IndexCatalogCorruption(message))
                    if message.contains("escaped its exact serving prefix")
            ));
        }
        db.close().await.unwrap();

        let mismatch_db = test_db("secondary-exact-range-owner-mismatch").await;
        let mismatch = active_read_handle(
            &mismatch_db,
            SecondaryIndexDefinition::node_range("User", "rank").unwrap(),
        )
        .await;
        let mismatch_definition = mismatch.secondary_definition().unwrap();
        let mismatch_key = secondary_entry_key(
            mismatch.scope(),
            mismatch.index_id(),
            mismatch.generation(),
            mismatch_definition,
            CanonicalSecondaryValue::range_string(StorageRangeIndexDirection::Asc, "a"),
            IndexEntityId::new(1),
        )
        .unwrap();
        mismatch_db
            .put(
                mismatch_key.clone(),
                encode_secondary_entry(&SecondaryEntryValue {
                    index_id: mismatch.index_id(),
                    generation: mismatch.generation(),
                    lane: definition_lane(mismatch_definition),
                    entity_id: IndexEntityId::new(2),
                }),
            )
            .await
            .unwrap();
        assert!(matches!(
            scan_active_range_generation_with_membership(
                &mismatch_db,
                &mismatch,
                None,
                None,
                &[],
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("key/value owners disagree")
        ));
        mismatch_db
            .put(mismatch_key, Bytes::from_static(b"malformed range owner"))
            .await
            .unwrap();
        assert!(scan_active_range_generation_with_membership(
            &mismatch_db,
            &mismatch,
            None,
            None,
            &[],
        )
        .await
        .is_err());
        mismatch_db.close().await.unwrap();

        for (database, authoritative) in [
            (
                "secondary-exact-range-stale-authority",
                encode_properties(&[
                    Property::string("$label", "User"),
                    Property::string("rank", "different"),
                ]),
            ),
            (
                "secondary-exact-range-malformed-authority",
                Bytes::from_static(b"malformed authoritative properties"),
            ),
        ] {
            let authority_db = test_db(database).await;
            let authority = active_read_handle(
                &authority_db,
                SecondaryIndexDefinition::node_range("User", "rank").unwrap(),
            )
            .await;
            put_read_entry(&authority_db, &authority, "a", 7).await;
            authority_db
                .put(
                    authoritative_property_key(
                        authority.scope(),
                        IndexEntity {
                            kind: IndexElementKind::Node,
                            id: IndexEntityId::new(7),
                        },
                    ),
                    authoritative,
                )
                .await
                .unwrap();
            let result = scan_active_range_generation_with_membership(
                &authority_db,
                &authority,
                None,
                None,
                &[],
            )
            .await;
            if database.contains("stale") {
                assert!(result.unwrap().is_empty());
            } else {
                assert!(result.is_err());
            }
            authority_db.close().await.unwrap();
        }
    }

    /// Covers the pure range-bound and checked-arithmetic contracts that lifecycle integration tests otherwise exercise only
    /// through their successful branches.
    #[test]
    fn secondary_helper_boundaries_are_total_and_typed() {
        assert_eq!(
            format!(
                "{:?}",
                SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()))
            ),
            "SecondaryIndexDriver { .. }"
        );

        // Bounds no range lane can encode or order are empty ranges.
        for query in [
            SecondaryRangeQuery::Lower {
                value: PropertyValue::Null,
                inclusive: true,
            },
            SecondaryRangeQuery::Upper {
                value: PropertyValue::Bool(true),
                inclusive: false,
            },
            SecondaryRangeQuery::Lower {
                value: PropertyValue::F64(f64::NAN),
                inclusive: false,
            },
            SecondaryRangeQuery::Between {
                lower: PropertyValue::I64(1),
                lower_inclusive: true,
                upper: PropertyValue::String("a".to_string()),
                upper_inclusive: true,
            },
            SecondaryRangeQuery::Between {
                lower: PropertyValue::Null,
                lower_inclusive: true,
                upper: PropertyValue::I64(5),
                upper_inclusive: true,
            },
        ] {
            for direction in [
                StorageRangeIndexDirection::Asc,
                StorageRangeIndexDirection::Desc,
            ] {
                assert!(secondary_range_scan_bounds(direction, &query)
                    .unwrap()
                    .is_none());
            }
        }

        for direction in [
            StorageRangeIndexDirection::Asc,
            StorageRangeIndexDirection::Desc,
        ] {
            for query in [
                SecondaryRangeQuery::Lower {
                    value: PropertyValue::String("a".to_string()),
                    inclusive: false,
                },
                SecondaryRangeQuery::Lower {
                    value: PropertyValue::String("a".to_string()),
                    inclusive: true,
                },
                SecondaryRangeQuery::Upper {
                    value: PropertyValue::String("b".to_string()),
                    inclusive: false,
                },
                SecondaryRangeQuery::Upper {
                    value: PropertyValue::String("b".to_string()),
                    inclusive: true,
                },
                SecondaryRangeQuery::Between {
                    lower: PropertyValue::String("a".to_string()),
                    lower_inclusive: true,
                    upper: PropertyValue::String("b".to_string()),
                    upper_inclusive: true,
                },
                SecondaryRangeQuery::Between {
                    lower: PropertyValue::String("a".to_string()),
                    lower_inclusive: false,
                    upper: PropertyValue::String("b".to_string()),
                    upper_inclusive: false,
                },
            ] {
                assert!(secondary_range_scan_bounds(direction, &query)
                    .unwrap()
                    .is_some());
            }
        }
        assert!(secondary_range_scan_bounds(
            StorageRangeIndexDirection::Asc,
            &SecondaryRangeQuery::Between {
                lower: PropertyValue::String("b".to_string()),
                lower_inclusive: true,
                upper: PropertyValue::String("a".to_string()),
                upper_inclusive: true,
            },
        )
        .unwrap()
        .is_none());
        assert!(secondary_range_scan_bounds(
            StorageRangeIndexDirection::Desc,
            &SecondaryRangeQuery::Between {
                lower: PropertyValue::String("same".to_string()),
                lower_inclusive: false,
                upper: PropertyValue::String("same".to_string()),
                upper_inclusive: true,
            },
        )
        .unwrap()
        .is_none());

        assert_eq!(checked_add(2, 3, "fixture").unwrap(), 5);
        assert!(matches!(
            checked_add(u64::MAX, 1, "fixture"),
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message == "secondary fixture overflowed"
        ));
        assert!(matches!(
            operation_error(crate::index_lifecycle::IndexOperationModelError::ZeroClaimSequence),
            HelixDbError::InvariantViolation(message)
                if message.contains("claim sequence must be non-zero")
        ));

        let non_unique =
            validated(SecondaryIndexDefinition::node_equality("User", "value").unwrap());
        let ValidatedDynamicIndexDefinition::Secondary(non_unique) = non_unique else {
            unreachable!("secondary fixture is type-checked")
        };
        assert!(matches!(
            mutation_value_error(
                &non_unique,
                IndexEntityId::new(7),
                SecondaryValueError::UnsupportedEquality("Array"),
            ),
            HelixDbError::SecondaryIndexValue(SecondaryIndexValueError::UnsupportedEqualityValue {
                value_type: "Array"
            })
        ));

        let unique =
            validated(SecondaryIndexDefinition::node_unique_equality("User", "value").unwrap());
        let ValidatedDynamicIndexDefinition::Secondary(unique) = unique else {
            unreachable!("secondary fixture is type-checked")
        };
        assert!(matches!(
            mutation_value_error(
                &unique,
                IndexEntityId::new(8),
                SecondaryValueError::UnsupportedEquality("Object"),
            ),
            HelixDbError::UnsupportedUniqueIndexValueType {
                element: helix_planner::catalog::ElementKind::Node,
                entity_id: 8,
                value_type,
                ..
            } if value_type == "Object"
        ));

        let edge_unique =
            validated(SecondaryIndexDefinition::edge_unique_equality("PAID", "value").unwrap());
        let ValidatedDynamicIndexDefinition::Secondary(edge_unique) = edge_unique else {
            unreachable!("secondary fixture is type-checked")
        };
        assert_eq!(
            mutation_value_error(
                &edge_unique,
                IndexEntityId::new(9),
                SecondaryValueError::UnsupportedEquality("Object"),
            )
            .to_string(),
            "Unique edge equality index PAID.value does not support value type Object on edge 9"
        );
        let edge_plain =
            validated(SecondaryIndexDefinition::edge_equality("PAID", "value").unwrap());
        let ValidatedDynamicIndexDefinition::Secondary(edge_plain) = edge_plain else {
            unreachable!("secondary fixture is type-checked")
        };
        assert!(matches!(
            mutation_value_error(
                &edge_plain,
                IndexEntityId::new(9),
                SecondaryValueError::UnsupportedEquality("Object"),
            ),
            HelixDbError::SecondaryIndexValue(SecondaryIndexValueError::UnsupportedEqualityValue {
                value_type: "Object"
            })
        ));
    }

    /// Proves both old-value and new-value validation failures stop before a
    /// graph transaction stages any secondary mutation.
    #[tokio::test]
    async fn mutation_rejects_unsupported_values_on_both_sides() {
        for (definition, kind) in [
            (
                SecondaryIndexDefinition::node_equality("User", "value"),
                IndexElementKind::Node,
            ),
            (
                SecondaryIndexDefinition::edge_unique_equality("User", "value"),
                IndexElementKind::Edge,
            ),
        ] {
            let db = test_db("secondary-unsupported-mutation-values").await;
            let transaction = db
                .begin(IsolationLevel::SerializableSnapshot)
                .expect("secondary mutation transaction begins");
            let ValidatedDynamicIndexDefinition::Secondary(definition) =
                validated(definition.unwrap())
            else {
                unreachable!("secondary fixture is type-checked")
            };
            let unique = definition.unique();
            let mutations = SecondaryMutationSet {
                targets: vec![SecondaryMutationTarget {
                    index_id: IndexId::initial(),
                    generation: IndexGenerationId::initial(),
                    definition,
                    mode: SecondaryMutationMode::MaintainActive,
                }],
            };
            let unsupported = [
                Property::string("$label", "User"),
                Property::new("value", PropertyValue::Array(vec![PropertyValue::I64(1)])),
            ];
            for (before, after) in [(&unsupported[..], &[][..]), (&[][..], &unsupported[..])] {
                let result = maintain_entity(
                    &transaction,
                    DataScope::LegacyUnscoped,
                    &mutations,
                    kind,
                    9,
                    before,
                    after,
                )
                .await;
                // A unique index names the entity and its kind; a non-unique
                // one reports only the value.
                assert!(
                    if unique {
                        matches!(
                            &result,
                            Err(HelixDbError::UnsupportedUniqueIndexValueType {
                                element: helix_planner::catalog::ElementKind::Edge,
                                entity_id: 9,
                                value_type,
                                ..
                            }) if value_type == "Array"
                        )
                    } else {
                        matches!(
                            &result,
                            Err(HelixDbError::SecondaryIndexValue(
                                SecondaryIndexValueError::UnsupportedEqualityValue {
                                    value_type: "Array"
                                }
                            ))
                        )
                    },
                    "{kind:?}: {result:?}"
                );
            }
            drop(transaction);
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Proves missing and unsupported authoritative rows fail closed while a
    /// unique generation releases its applied-state validation rows.
    #[tokio::test]
    async fn source_and_unique_validation_corruption_are_typed() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-source-validation-corruption", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let ValidatedDynamicIndexDefinition::Secondary(secondary_definition) = &definition
            else {
                unreachable!("secondary fixture is type-checked")
            };
            put_source(&db, scope, kind, 0, &user_properties("owner@example.com")).await;
            let (operation_id, _, _) = create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            assert_eq!(
                drive_one(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Progressed
            );
            let operation = read_operation(&db, scope, operation_id)
                .await
                .unwrap()
                .expect("secondary build operation remains durable");
            let progress = PrefixScanProgress {
                cursor: None,
                counters: OperationCounters::default(),
            };

            let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
            transaction.delete(source_key(scope, kind, 0)).unwrap();
            transaction.commit().await.unwrap();
            let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
            assert!(matches!(
                validate_and_release_applied(
                    &transaction,
                    scope,
                    &operation,
                    secondary_definition,
                    &progress,
                    SearchIndexBackfillLimits::default().batch(),
                )
                .await,
                Err(HelixDbError::IndexCatalogCorruption(message))
                    if message.contains("source row disappeared")
            ));
            drop(transaction);

            let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
            transaction
                .put(
                    source_key(scope, kind, 0),
                    encode_properties(&[
                        Property::string("$label", "User"),
                        Property::new("email", PropertyValue::Array(vec![PropertyValue::I64(1)])),
                    ]),
                )
                .unwrap();
            transaction.commit().await.unwrap();
            let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
            assert!(matches!(
                validate_and_release_applied(
                    &transaction,
                    scope,
                    &operation,
                    secondary_definition,
                    &progress,
                    SearchIndexBackfillLimits::default().batch(),
                )
                .await,
                Err(HelixDbError::IndexCatalogCorruption(message))
                    if message.contains("source is unsupported")
            ));
            drop(transaction);
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Storage writes keys of at most `u16::MAX` bytes and a tenant envelope
    /// takes 17 of them, so the longest indexable string depends on the scope.
    #[test]
    fn canonical_values_fit_the_storage_key_limit_of_their_scope() {
        let tenant = DataScope::Tenant(crate::encoding::v2::keys::scope::TenantId::from_u128(7));
        for (definition, unscoped) in [
            (
                SecondaryIndexDefinition::node_equality("User", "email"),
                65_499,
            ),
            (
                SecondaryIndexDefinition::node_unique_equality("User", "email"),
                65_499,
            ),
            (
                SecondaryIndexDefinition::edge_unique_equality("User", "email"),
                65_499,
            ),
            (
                SecondaryIndexDefinition::node_range("User", "email"),
                65_505,
            ),
        ] {
            let ValidatedDynamicIndexDefinition::Secondary(definition) =
                validated(definition.expect("test definition is valid"))
            else {
                unreachable!("test definition is secondary");
            };
            for (scope, longest) in [
                (DataScope::LegacyUnscoped, unscoped),
                (tenant, unscoped - 17),
            ] {
                let project = |length: usize| {
                    storable_value(
                        scope,
                        IndexId::initial(),
                        IndexGenerationId::initial(),
                        &definition,
                        &user_properties(&"x".repeat(length)),
                        IndexEntityId::initial(),
                    )
                };
                assert!(matches!(project(longest), Ok(Some(_))));
                assert!(matches!(
                    project(longest + 1),
                    Err(SecondaryValueError::Oversized {
                        encoded_len,
                        maximum: STORAGE_KEY_MAX_LEN,
                    }) if encoded_len == STORAGE_KEY_MAX_LEN + 1
                ));
            }
        }
    }

    fn user_properties(value: &str) -> Vec<Property> {
        vec![
            Property::string("$label", "User"),
            Property::string("email", value),
        ]
    }

    fn source_key(scope: DataScope, kind: IndexElementKind, entity_id: u64) -> Bytes {
        match kind {
            IndexElementKind::Node => DataKey::Data {
                scope,
                kind: DataKeyKind::NodeProperty(NodePropertyKey::new(entity_id)),
            }
            .to_bytes(),
            IndexElementKind::Edge => DataKey::Data {
                scope,
                kind: DataKeyKind::EdgePropertyById(EdgePropertyByIdKey::new(entity_id)),
            }
            .to_bytes(),
        }
    }

    fn source_cursor(scope: DataScope, kind: IndexElementKind, entity_id: u64) -> IndexCursor {
        IndexCursor::try_new(source_key(scope, kind, entity_id))
            .expect("complete typed source key is a valid cursor")
    }

    async fn put_source(
        db: &Db,
        scope: DataScope,
        kind: IndexElementKind,
        entity_id: u64,
        properties: &[Property],
    ) {
        crate::index_lifecycle::label_source::testing::put_source_row(
            db, scope, kind, entity_id, properties,
        )
        .await;
    }

    async fn create_build(
        db: &Db,
        scope: DataScope,
        definition: &ValidatedDynamicIndexDefinition,
        upper_entity_id: u64,
    ) -> (IndexOperationId, IndexId, IndexGenerationId) {
        // A unique edge index raises the store to version 10, which only a
        // store an open has admitted to version 8 accepts. Admitting moves
        // label reads to exact keys, so it must precede the source rows.
        assert!(
            !matches!(
                definition,
                ValidatedDynamicIndexDefinition::Secondary(
                    ValidatedSecondaryIndexDefinition::EdgeEquality { unique: true, .. }
                )
            ) || crate::index_lifecycle::dropped::admitted(db)
                .await
                .expect("storage version reads"),
            "admit the fixture store before writing sources for a unique edge build"
        );
        let receipt = create_index_operation(
            db,
            scope,
            definition.clone(),
            helix_planner::ir::IndexCreateMode::ErrorIfExists,
            InitialBuildProgress::secondary(source_cursor(
                scope,
                definition.identity().element_kind(),
                upper_entity_id,
            )),
        )
        .await
        .expect("secondary build is enqueued");
        let IndexDdlReceipt::Accepted {
            operation_id,
            index_id,
            generation,
        } = receipt
        else {
            panic!("new secondary definition must enqueue a build");
        };
        (operation_id, index_id, generation)
    }

    async fn drive_one(
        db: &Db,
        driver: &SecondaryIndexDriver,
        operation_id: IndexOperationId,
        claim_sequence: &mut u64,
    ) -> CommittedOperationStep {
        drive_one_with_limits(
            db,
            driver,
            operation_id,
            claim_sequence,
            SearchIndexBackfillLimits::default().batch(),
        )
        .await
    }

    async fn drive_one_with_limits(
        db: &Db,
        driver: &SecondaryIndexDriver,
        operation_id: IndexOperationId,
        claim_sequence: &mut u64,
        limits: SearchIndexBatchLimits,
    ) -> CommittedOperationStep {
        let now_unix_millis = NOW_MILLIS
            .checked_add(*claim_sequence)
            .expect("test lifecycle clock remains bounded");
        drive_one_at(
            db,
            driver,
            operation_id,
            WriterEpoch::from_bytes([0x5A; 16]).expect("writer epoch is non-nil"),
            claim_sequence,
            limits,
            now_unix_millis,
        )
        .await
    }

    /// Observes, claims and runs one step as `writer_epoch`, which must not
    /// hold the claim already: a process that holds it is running that step.
    async fn drive_one_at(
        db: &Db,
        driver: &SecondaryIndexDriver,
        operation_id: IndexOperationId,
        writer_epoch: WriterEpoch,
        claim_sequence: &mut u64,
        limits: SearchIndexBatchLimits,
        mut now_unix_millis: u64,
    ) -> CommittedOperationStep {
        let eligible = loop {
            let observation =
                observe_operation_pointer(db, operation_id, writer_epoch, now_unix_millis)
                    .await
                    .expect("operation pointer is readable");
            match observation {
                OperationPointerObservation::Eligible(eligible) => break eligible,
                OperationPointerObservation::Delayed { delay_millis } => {
                    now_unix_millis = now_unix_millis
                        .checked_add(delay_millis)
                        .expect("test lifecycle clock remains bounded");
                }
                observation @ OperationPointerObservation::ClaimedByCurrentWriter(_)
                | observation @ OperationPointerObservation::StalePointerRemoved => {
                    panic!("queued secondary operation must be eligible: {observation:?}");
                }
            }
        };
        let sequence = ClaimSequence::new(*claim_sequence).expect("claim sequence is non-zero");
        *claim_sequence = claim_sequence
            .checked_add(1)
            .expect("test claim sequence remains bounded");
        let claimed = claim_operation(
            db,
            &eligible,
            writer_epoch,
            sequence,
            now_unix_millis,
            ClaimPermission::Normal,
        )
        .await
        .expect("secondary claim succeeds")
        .expect("exact queued revision is claimable");
        execute_claimed_step(db, &claimed, driver, limits, now_unix_millis)
            .await
            .expect("secondary step commits")
    }

    async fn drive_to_terminal(
        db: &Db,
        driver: &SecondaryIndexDriver,
        operation_id: IndexOperationId,
        claim_sequence: &mut u64,
    ) -> CommittedOperationStep {
        for _ in 0..32 {
            let step = drive_one(db, driver, operation_id, claim_sequence).await;
            if !matches!(step, CommittedOperationStep::Progressed) {
                return step;
            }
        }
        panic!("secondary operation exceeded bounded test checkpoints")
    }

    async fn drive_until_catch_up(
        db: &Db,
        driver: &SecondaryIndexDriver,
        operation_id: IndexOperationId,
        claim_sequence: &mut u64,
    ) -> IndexOperationRecord {
        drive_until_stage(db, driver, operation_id, claim_sequence, |stage| {
            matches!(stage, SecondaryBuildStage::CatchUp(_))
        })
        .await;
        read_operation(db, DataScope::LegacyUnscoped, operation_id)
            .await
            .expect("secondary operation is readable")
            .expect("secondary operation exists")
    }

    fn one_entity_limits() -> SearchIndexBatchLimits {
        SearchIndexBatchLimits::try_new(
            std::num::NonZeroUsize::new(1).expect("one is positive"),
            std::num::NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
            std::num::NonZeroU64::new(32).expect("operation limit is positive"),
            std::num::NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
            std::num::NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
        )
        .expect("single-entity test limits are internally consistent")
    }

    fn one_plan_output_limits() -> SearchIndexBatchLimits {
        SearchIndexBatchLimits::try_new(
            std::num::NonZeroUsize::new(3).expect("three is positive"),
            std::num::NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
            std::num::NonZeroU64::new(2).expect("two writes are positive"),
            std::num::NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
            std::num::NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
        )
        .expect("one-plan output limits are internally consistent")
    }

    async fn read_index(
        db: &Db,
        scope: DataScope,
        definition: &ValidatedDynamicIndexDefinition,
    ) -> IndexRecordV2 {
        let key = scoped_index_key(scope, ScopedKey::index_record(definition.identity()));
        let value = db
            .get(key)
            .await
            .expect("canonical secondary row is readable")
            .expect("canonical secondary row exists");
        decode_index_record(&value).expect("canonical secondary row decodes")
    }

    async fn generation_rows(
        db: &Db,
        scope: DataScope,
        kind: RecordKind,
        index_id: IndexId,
        generation: IndexGenerationId,
    ) -> Vec<(Bytes, Bytes)> {
        let prefix = generation_prefix(scope, kind, index_id, generation);
        let mut rows = db
            .scan_prefix(prefix, ..)
            .await
            .expect("secondary generation prefix is readable");
        let mut collected = Vec::new();
        while let Some(row) = rows.next().await.expect("secondary row is readable") {
            collected.push((row.key, row.value));
        }
        collected
    }

    /// Commits one graph write and records its build deltas in `driver`'s
    /// ledgers, as a writer's mutation permit does.
    async fn mutate_source(
        db: &Db,
        driver: &SecondaryIndexDriver,
        scope: DataScope,
        kind: IndexElementKind,
        entity_id: u64,
        before: &[Property],
        after: &[Property],
    ) -> Result<()> {
        let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
        let mutations = load_mutation_set(&transaction, scope).await?;
        let staged = maintain_entity(
            &transaction,
            scope,
            &mutations,
            kind,
            entity_id,
            before,
            after,
        )
        .await?;
        crate::index_lifecycle::label_source::testing::stage_labels(
            &transaction,
            scope,
            kind,
            entity_id,
            before,
            after,
        )
        .await;
        let key = source_key(scope, kind, entity_id);
        if after.is_empty() {
            transaction.delete(key)?;
        } else {
            transaction.put(key, encode_properties(after))?;
        }
        let committed = transaction.commit().await;
        driver.scope_gates.delta_ledgers().record(staged);
        committed?;
        Ok(())
    }

    /// Applies a write the way writers did before they claimed unique
    /// values during builds: the source row and a coalesced build delta, with
    /// the generation's entries untouched. A build that began before an
    /// upgrade still holds such deltas, and the stale claims they leave.
    #[allow(
        clippy::too_many_arguments,
        reason = "a legacy write names its generation, entity, and both property sets"
    )]
    async fn legacy_building_write(
        db: &Db,
        driver: &SecondaryIndexDriver,
        scope: DataScope,
        definition: &ValidatedDynamicIndexDefinition,
        index_id: IndexId,
        generation: IndexGenerationId,
        entity_id: u64,
        before: &[Property],
        after: &[Property],
    ) {
        let ValidatedDynamicIndexDefinition::Secondary(secondary) = definition else {
            panic!("a secondary definition");
        };
        let entity = IndexEntity {
            kind: secondary.element_kind(),
            id: IndexEntityId::new(entity_id),
        };
        let transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("legacy write begins");
        let delta_key = scoped_index_key(
            scope,
            ScopedKey::BuildDelta(IndexEntityStateKey {
                index_id,
                generation,
                entity,
            }),
        );
        if transaction
            .get(&delta_key)
            .await
            .expect("legacy delta reads")
            .is_none()
        {
            transaction
                .put(
                    delta_key.clone(),
                    encode_build_delta(&CoalescedBuildDeltaValue {
                        index_id,
                        generation,
                        entity_kind: entity.kind,
                        entity_id: entity.id,
                        state: CoalescedBuildDeltaState::SecondaryBefore(
                            canonical_value(secondary, before, entity.id).ok().flatten(),
                        ),
                    }),
                )
                .expect("legacy delta stages");
        }
        crate::index_lifecycle::label_source::testing::stage_labels(
            &transaction,
            scope,
            entity.kind,
            entity_id,
            before,
            after,
        )
        .await;
        let key = source_key(scope, entity.kind, entity_id);
        if after.is_empty() {
            transaction.delete(key).expect("legacy delete stages");
        } else {
            transaction
                .put(key, encode_properties(after))
                .expect("legacy source stages");
        }
        transaction.commit().await.expect("legacy write commits");
        // That binary ran in an earlier process, whose deltas a new ledger
        // finds by scanning; one written in this process must be recorded
        // like any other.
        let mut staged = delta_ledger::StagedBuildDeltas::default();
        staged.push(
            delta_ledger::DeltaGeneration {
                scope,
                index_id,
                generation,
            },
            delta_key,
        );
        driver.scope_gates.delta_ledgers().record(staged);
    }

    #[tokio::test]
    async fn builder_and_active_mutations_cover_insert_update_delete_and_label_move() {
        let db = test_db("secondary-builder-active-mutations").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let alice = user_properties("alice@example.com");
        put_source(&db, scope, IndexElementKind::Node, 0, &alice).await;
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;

        assert_eq!(
            drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        assert!(matches!(
            read_index(&db, scope, &definition).await.state(),
            IndexStateV2::Active { .. }
        ));
        assert_eq!(
            generation_rows(
                &db,
                scope,
                RecordKind::SecondaryEqualityBitmap,
                index_id,
                generation,
            )
            .await
            .len(),
            1
        );

        let bob = user_properties("bob@example.com");
        mutate_source(&db, &driver, scope, IndexElementKind::Node, 1, &[], &bob)
            .await
            .expect("active insert maintains its entry");
        let charlie = user_properties("charlie@example.com");
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            1,
            &bob,
            &charlie,
        )
        .await
        .expect("active update moves its entry");
        let admin = vec![
            Property::string("$label", "Admin"),
            Property::string("email", "charlie@example.com"),
        ];
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            1,
            &charlie,
            &admin,
        )
        .await
        .expect("label move removes the old scoped entry");
        mutate_source(&db, &driver, scope, IndexElementKind::Node, 0, &alice, &[])
            .await
            .expect("active delete removes its entry");

        assert!(generation_rows(
            &db,
            scope,
            RecordKind::SecondaryEqualityBitmap,
            index_id,
            generation,
        )
        .await
        .is_empty());
        db.close().await.expect("secondary test database closes");
    }

    #[tokio::test]
    async fn every_node_and_edge_equality_and_range_shape_builds_its_exact_lane() {
        let fixtures = [
            (
                SecondaryIndexDefinition::node_equality("User", "email")
                    .expect("node equality definition"),
                SecondaryEntryLane::NodeEquality,
            ),
            (
                SecondaryIndexDefinition::node_unique_equality("Account", "username")
                    .expect("node unique definition"),
                SecondaryEntryLane::NodeUniqueEquality,
            ),
            (
                SecondaryIndexDefinition::node_range("Person", "age")
                    .expect("node ascending range definition"),
                SecondaryEntryLane::NodeRangeAscending,
            ),
            (
                SecondaryIndexDefinition::node_range_desc("Score", "points")
                    .expect("node descending range definition"),
                SecondaryEntryLane::NodeRangeDescending,
            ),
            (
                SecondaryIndexDefinition::edge_equality("FOLLOWS", "kind")
                    .expect("edge equality definition"),
                SecondaryEntryLane::EdgeEquality,
            ),
            (
                SecondaryIndexDefinition::edge_unique_equality("PAID", "eventId")
                    .expect("edge unique definition"),
                SecondaryEntryLane::EdgeUniqueEquality,
            ),
            (
                SecondaryIndexDefinition::edge_range("RATED", "weight")
                    .expect("edge ascending range definition"),
                SecondaryEntryLane::EdgeRangeAscending,
            ),
            (
                SecondaryIndexDefinition::edge_range_desc("RANKED", "rank")
                    .expect("edge descending range definition"),
                SecondaryEntryLane::EdgeRangeDescending,
            ),
        ];

        for (ordinal, (definition, expected_lane)) in fixtures.into_iter().enumerate() {
            let db = test_db(&format!("secondary-definition-shape-{ordinal}")).await;
            if expected_lane == SecondaryEntryLane::EdgeUniqueEquality {
                crate::index_lifecycle::dropped::admit_fixture(&db).await;
            }
            let scope = DataScope::LegacyUnscoped;
            let definition = validated(definition);
            let identity = definition.identity();
            let properties = vec![
                Property::string("$label", identity.label().as_str()),
                Property::string(identity.property().as_str(), "ordered-value"),
            ];
            put_source(&db, scope, identity.element_kind(), 0, &properties).await;
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            let bitmap = matches!(
                definition,
                ValidatedDynamicIndexDefinition::Secondary(
                    ValidatedSecondaryIndexDefinition::NodeEquality { unique: false, .. }
                        | ValidatedSecondaryIndexDefinition::EdgeEquality { unique: false, .. }
                )
            );
            let rows = generation_rows(
                &db,
                scope,
                if bitmap {
                    RecordKind::SecondaryEqualityBitmap
                } else {
                    RecordKind::SecondaryEntry
                },
                index_id,
                generation,
            )
            .await;
            assert_eq!(rows.len(), 1);
            match IndexKey::parse_from_slice(scope, &rows[0].0)
                .expect("generation-qualified secondary entry key decodes")
            {
                IndexKey::Data {
                    kind: ScopedKey::SecondaryEntry(key),
                    ..
                } => assert_eq!(key.lane(), expected_lane),
                IndexKey::Data {
                    kind: ScopedKey::SecondaryEqualityBitmap(key),
                    ..
                } if bitmap => assert_eq!(key.element_kind, identity.element_kind()),
                IndexKey::Global { .. } | IndexKey::Data { .. } => {
                    panic!("secondary entry prefix contains its exact typed family")
                }
            }
            db.close().await.expect("secondary shape database closes");
        }
    }

    #[tokio::test]
    async fn shared_edge_equality_builds_one_bitmap_and_serves_one_point_read() {
        crate::index_lifecycle::secondary::EqualityReadObserver::default()
            .scope(async {
                let db = test_db("secondary-shared-edge-bitmap-read").await;
                let scope =
                    DataScope::Tenant(crate::encoding::v2::keys::scope::TenantId::from_u128(
                        0xFD00_0000_0000_0000_0000_0000_0000_0007,
                    ));
                let definition = validated(
                    SecondaryIndexDefinition::edge_equality("FOLLOWS", "kind")
                        .expect("edge equality definition validates"),
                );
                for edge_id in 0..8 {
                    put_source(
                        &db,
                        scope,
                        IndexElementKind::Edge,
                        edge_id,
                        &[
                            Property::string("$label", "FOLLOWS"),
                            Property::string("kind", "shared"),
                        ],
                    )
                    .await;
                }
                let (operation_id, index_id, generation) =
                    create_build(&db, scope, &definition, 7).await;
                let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
                let mut claim_sequence = 1;
                assert_eq!(
                    drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                    CommittedOperationStep::Completed
                );
                let rows = generation_rows(
                    &db,
                    scope,
                    RecordKind::SecondaryEqualityBitmap,
                    index_id,
                    generation,
                )
                .await;
                assert_eq!(rows.len(), 1);
                assert_eq!(
                    SecondaryEqualityBitmapValue::decode(&rows[0].1)
                        .expect("edge equality bitmap decodes")
                        .ids()
                        .iter()
                        .collect::<Vec<_>>(),
                    (0..8).collect::<Vec<_>>()
                );
                let active = read_index(&db, scope, &definition).await;
                let handle = ActiveIndexHandle::try_from_record(scope, &active)
                    .expect("active edge equality handle projects");
                reset_equality_read_metrics();
                assert_eq!(
                    lookup_active_equality_generation(
                        &db,
                        &handle,
                        &PropertyValue::String("shared".to_string()),
                    )
                    .await
                    .expect("edge equality bitmap lookup succeeds")
                    .iter()
                    .collect::<Vec<_>>(),
                    (0..8).collect::<Vec<_>>()
                );
                assert_eq!(
                    equality_read_metrics(),
                    SecondaryEqualityReadMetrics {
                        point_reads: 1,
                        multi_get_calls: 0,
                        scans: 0,
                        graph_reads: 0,
                    }
                );
                db.close().await.expect("edge bitmap database closes");
            })
            .await
    }

    #[tokio::test]
    async fn bitmap_reconciliation_persists_physical_and_applied_state_together() {
        let db = test_db("secondary-bitmap-reconciliation-state").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "status")
                .expect("node equality definition validates"),
        );
        let ValidatedDynamicIndexDefinition::Secondary(definition) = definition else {
            unreachable!("secondary fixture is type-checked")
        };
        let entity = IndexEntity {
            kind: IndexElementKind::Node,
            id: IndexEntityId::initial(),
        };
        let applied_key = scoped_index_key(
            scope,
            ScopedKey::AppliedState(IndexEntityStateKey {
                index_id: IndexId::initial(),
                generation: IndexGenerationId::initial(),
                entity,
            }),
        );
        let next = CanonicalSecondaryValue::equality_string("ready");
        let ReconciliationPlan::Writes(plan) = reconciliation_plan_from_observations(
            scope,
            IndexId::initial(),
            IndexGenerationId::initial(),
            &definition,
            entity,
            applied_key.clone(),
            &HeldValue::Unconfirmed(None),
            Some(&next),
            &BTreeMap::new(),
            AppliedStateDisposition::Retain,
        )
        .expect("bitmap reconciliation plan validates") else {
            panic!("fresh bitmap membership cannot be blocked")
        };
        let transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("bitmap reconciliation transaction begins");
        plan.stage(&transaction)
            .expect("bitmap reconciliation stages");
        transaction
            .commit()
            .await
            .expect("bitmap reconciliation commits");

        assert!(db
            .get(&applied_key)
            .await
            .expect("applied state is readable")
            .is_some());
        let bitmap_key = secondary_entry_key(
            scope,
            IndexId::initial(),
            IndexGenerationId::initial(),
            &definition,
            next,
            entity.id,
        )
        .expect("bitmap key validates");
        assert_eq!(
            SecondaryEqualityBitmapValue::decode(
                &db.get(bitmap_key)
                    .await
                    .expect("bitmap is readable")
                    .expect("bitmap exists"),
            )
            .expect("bitmap decodes")
            .ids()
            .iter()
            .collect::<Vec<_>>(),
            vec![entity.id.get()]
        );
        db.close()
            .await
            .expect("bitmap reconciliation database closes");
    }

    #[tokio::test]
    async fn bitmap_source_scan_retains_applied_state_for_catch_up() {
        let db = test_db("secondary-bitmap-source-scan-state").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "status")
                .expect("node equality definition validates"),
        );
        put_source(
            &db,
            scope,
            IndexElementKind::Node,
            0,
            &[
                Property::string("$label", "User"),
                Property::string("status", "ready"),
            ],
        )
        .await;
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        assert_eq!(
            drive_one(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Progressed
        );
        assert_eq!(
            generation_rows(&db, scope, RecordKind::AppliedState, index_id, generation,)
                .await
                .len(),
            1
        );
        db.close()
            .await
            .expect("bitmap source scan database closes");
    }

    #[tokio::test]
    async fn removal_bearing_bitmap_changes_merge_or_tombstone() {
        let db = test_db("secondary-mixed-bitmap-changes").await;
        let handle = active_read_handle(
            &db,
            SecondaryIndexDefinition::node_equality("User", "status")
                .expect("node equality definition validates"),
        )
        .await;
        let definition = handle
            .secondary_definition()
            .expect("secondary handle retains its definition");
        let key = secondary_entry_key(
            handle.scope(),
            handle.index_id(),
            handle.generation(),
            definition,
            CanonicalSecondaryValue::equality_string("shared"),
            IndexEntityId::initial(),
        )
        .expect("bitmap key validates");
        db.put(
            &key,
            SecondaryEqualityBitmapValue::new(roaring::RoaringTreemap::from_iter([1, 2])).encode(),
        )
        .await
        .expect("initial bitmap persists");

        let transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("mixed bitmap transaction begins");
        stage_bitmap_changes(
            &transaction,
            &BTreeMap::from([(key.clone(), BTreeMap::from([(1, false), (3, true)]))]),
        )
        .expect("mixed removal and addition stages");
        transaction
            .commit()
            .await
            .expect("mixed bitmap transaction commits");
        assert_eq!(
            SecondaryEqualityBitmapValue::decode(
                &db.get(&key)
                    .await
                    .expect("replacement bitmap is readable")
                    .expect("replacement bitmap remains present"),
            )
            .expect("replacement bitmap decodes")
            .ids()
            .iter()
            .collect::<Vec<_>>(),
            vec![2, 3]
        );

        let transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("bitmap deletion transaction begins");
        stage_bitmap_changes(
            &transaction,
            &BTreeMap::from([(key.clone(), BTreeMap::from([(2, false), (3, false)]))]),
        )
        .expect("complete removal stages");
        transaction
            .commit()
            .await
            .expect("bitmap deletion transaction commits");
        assert_eq!(
            db.get(&key).await.expect("deleted bitmap key is readable"),
            None
        );

        db.close().await.expect("mixed bitmap database closes");
    }

    #[tokio::test]
    async fn corrupt_node_and_edge_equality_rows_fail_closed_without_failing_a_flush() {
        for (kind, definition) in [
            (
                "node",
                SecondaryIndexDefinition::node_equality("User", "status")
                    .expect("node equality definition validates"),
            ),
            (
                "edge",
                SecondaryIndexDefinition::edge_equality("FOLLOWS", "status")
                    .expect("edge equality definition validates"),
            ),
        ] {
            let db = test_db(&format!("secondary-corrupt-{kind}-equality")).await;
            let handle = active_read_handle(&db, definition).await;
            let key = secondary_entry_key(
                handle.scope(),
                handle.index_id(),
                handle.generation(),
                handle
                    .secondary_definition()
                    .expect("secondary handle retains its definition"),
                CanonicalSecondaryValue::equality_string("corrupt"),
                IndexEntityId::initial(),
            )
            .expect("equality bitmap key validates");
            let corrupt = Bytes::from_static(b"corrupt-equality-bitmap");
            let validated = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
            assert!(
                crate::transaction::Mutation::put(&validated, &key, &corrupt).is_err(),
                "{kind} equality corruption"
            );
            drop(validated);
            // Corrupted outside Helix and already flushed: staging never reads
            // it, the memtable flush still builds, and reads fail closed.
            db.put(&key, corrupt.clone()).await.unwrap();
            let memtable = slatedb::config::FlushOptions {
                flush_type: slatedb::config::FlushType::MemTable,
            };
            db.flush_with_options(memtable.clone()).await.unwrap();

            let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
            stage_bitmap_changes(
                &transaction,
                &BTreeMap::from([(key.clone(), BTreeMap::from([(1, false)]))]),
            )
            .expect("staging never reads the corrupt row");
            transaction.commit().await.unwrap();
            db.flush_with_options(memtable).await.unwrap();
            assert!(db.get(&key).await.is_err(), "{kind} equality corruption");
            db.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn pure_bitmap_additions_commit_as_disjoint_merges() {
        let db = test_db("secondary-commutative-bitmap-additions").await;
        let handle = active_read_handle(
            &db,
            SecondaryIndexDefinition::node_equality("User", "status")
                .expect("node equality definition validates"),
        )
        .await;
        let definition = handle
            .secondary_definition()
            .expect("secondary handle retains its definition");
        let key = secondary_entry_key(
            handle.scope(),
            handle.index_id(),
            handle.generation(),
            definition,
            CanonicalSecondaryValue::equality_string("shared"),
            IndexEntityId::initial(),
        )
        .expect("bitmap key validates");
        db.put(
            &key,
            SecondaryEqualityBitmapValue::new(roaring::RoaringTreemap::from_iter([1])).encode(),
        )
        .await
        .expect("initial bitmap persists");

        let left = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("left bitmap transaction begins");
        let right = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("right bitmap transaction begins");
        stage_bitmap_changes(
            &left,
            &BTreeMap::from([(key.clone(), BTreeMap::from([(2, true)]))]),
        )
        .expect("left addition stages");
        stage_bitmap_changes(
            &right,
            &BTreeMap::from([(key.clone(), BTreeMap::from([(3, true)]))]),
        )
        .expect("right addition stages");

        left.commit().await.expect("left addition commits");
        right.commit().await.expect("right addition commits");
        assert_eq!(
            SecondaryEqualityBitmapValue::decode(
                &db.get(&key)
                    .await
                    .expect("merged bitmap is readable")
                    .expect("merged bitmap remains present"),
            )
            .expect("merged bitmap decodes")
            .ids()
            .iter()
            .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );

        db.close()
            .await
            .expect("commutative bitmap database closes");
    }

    #[tokio::test]
    async fn node_and_edge_equality_bitmap_races_respect_logical_members() {
        let fixtures = [
            (
                "node",
                SecondaryIndexDefinition::node_equality("User", "status").unwrap(),
            ),
            (
                "edge",
                SecondaryIndexDefinition::edge_equality("FOLLOWS", "status").unwrap(),
            ),
        ];
        for (kind, fixture) in fixtures {
            let facade = crate::HelixDB::open(crate::HelixDbSource::InMemory {
                database: format!("default-secondary-{kind}-races"),
            })
            .await
            .unwrap();
            let db = facade.inner_db();
            let handle = active_read_handle(&db, fixture).await;
            let definition = handle.secondary_definition().unwrap();

            for (left_present, right_present) in [(true, true), (false, false), (true, false)] {
                for left_first in [false, true] {
                    for overlap in [false, true] {
                        let key = secondary_entry_key(
                            handle.scope(),
                            handle.index_id(),
                            handle.generation(),
                            definition,
                            CanonicalSecondaryValue::equality_string(&format!(
                                "{left_present}-{right_present}-{left_first}-{overlap}"
                            )),
                            IndexEntityId::initial(),
                        )
                        .unwrap();
                        let right_id = if overlap { 1 } else { 2 };
                        let mut expected = roaring::RoaringTreemap::new();
                        for (id, present) in [(1, left_present), (right_id, right_present)] {
                            if !present {
                                expected.insert(id);
                            }
                        }
                        db.put(
                            &key,
                            SecondaryEqualityBitmapValue::new(expected.clone()).encode(),
                        )
                        .await
                        .unwrap();
                        // Direct commits with overlapping snapshots: no automatic retry.
                        let left = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
                        let right = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
                        for (txn, id, present) in
                            [(&left, 1, left_present), (&right, right_id, right_present)]
                        {
                            stage_bitmap_changes(
                                txn,
                                &BTreeMap::from([(key.clone(), BTreeMap::from([(id, present)]))]),
                            )
                            .unwrap();
                        }
                        let (first, second, first_change, second_change) = if left_first {
                            (left, right, (1, left_present), (right_id, right_present))
                        } else {
                            (right, left, (right_id, right_present), (1, left_present))
                        };
                        first.commit().await.unwrap();
                        let outcome = second.commit().await;
                        if overlap {
                            assert_eq!(
                                outcome.unwrap_err().kind(),
                                slatedb::ErrorKind::Transaction
                            );
                        } else {
                            outcome.expect("different equality members must not conflict");
                        }
                        for (id, present) in
                            [Some(first_change), (!overlap).then_some(second_change)]
                                .into_iter()
                                .flatten()
                        {
                            if present {
                                expected.insert(id);
                            } else {
                                expected.remove(id);
                            }
                        }
                        let actual = db
                            .get(&key)
                            .await
                            .unwrap()
                            .map(|bytes| {
                                SecondaryEqualityBitmapValue::decode(&bytes)
                                    .unwrap()
                                    .into_ids()
                            })
                            .unwrap_or_default();
                        assert_eq!(
                            actual, expected,
                            "{kind}: overlap={overlap}, left_first={left_first}"
                        );
                    }
                }
            }
            facade.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn source_scan_commits_no_more_than_the_configured_entity_batch() {
        let db = test_db("secondary-bounded-source-scan").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        for entity_id in 0..3 {
            put_source(
                &db,
                scope,
                IndexElementKind::Node,
                entity_id,
                &user_properties(&format!("user-{entity_id}@example.com")),
            )
            .await;
        }
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 2).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        let one_entity_limits = one_entity_limits();

        assert_eq!(
            drive_one_with_limits(
                &db,
                &driver,
                operation_id,
                &mut claim_sequence,
                one_entity_limits,
            )
            .await,
            CommittedOperationStep::Progressed
        );
        let operation = read_operation(&db, scope, operation_id)
            .await
            .expect("bounded operation is readable")
            .expect("bounded operation exists");
        assert!(matches!(
            operation.progress(),
            IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(
                SecondaryBuildStage::Scan(SourceScanProgress {
                    cursor: Some(_),
                    counters: OperationCounters { entities: 1, .. },
                    ..
                })
            ))
        ));
        assert_eq!(
            generation_rows(
                &db,
                scope,
                RecordKind::SecondaryEqualityBitmap,
                index_id,
                generation,
            )
            .await
            .len(),
            1
        );

        let mut build_completed = false;
        for _ in 0..16 {
            let step = drive_one_with_limits(
                &db,
                &driver,
                operation_id,
                &mut claim_sequence,
                one_entity_limits,
            )
            .await;
            if step == CommittedOperationStep::Completed {
                build_completed = true;
                break;
            }
            assert_eq!(step, CommittedOperationStep::Progressed);
        }
        assert!(
            build_completed,
            "bounded build completes within its stage bound"
        );
        assert_eq!(
            generation_rows(
                &db,
                scope,
                RecordKind::SecondaryEqualityBitmap,
                index_id,
                generation,
            )
            .await
            .len(),
            3
        );

        let receipt = drop_index_operation(&db, scope, &definition)
            .await
            .expect("bounded cleanup is enqueued");
        let IndexDdlReceipt::Accepted {
            operation_id: drop_id,
            ..
        } = receipt
        else {
            panic!("active secondary drop enqueues cleanup");
        };
        assert_eq!(
            drive_one_with_limits(
                &db,
                &driver,
                drop_id,
                &mut claim_sequence,
                one_entity_limits,
            )
            .await,
            CommittedOperationStep::Progressed
        );
        assert_eq!(
            generation_rows(
                &db,
                scope,
                RecordKind::SecondaryEqualityBitmap,
                index_id,
                generation,
            )
            .await
            .len(),
            2
        );
        let operation = read_operation(&db, scope, drop_id)
            .await
            .expect("bounded cleanup operation is readable")
            .expect("bounded cleanup operation exists");
        assert!(matches!(
            operation.progress(),
            IndexOperationProgress::SecondaryCleanup(SecondaryCleanupProgress::DeleteEntries(
                PrefixScanProgress {
                    cursor: Some(_),
                    ..
                }
            ))
        ));
        for _ in 0..16 {
            let step = drive_one_with_limits(
                &db,
                &driver,
                drop_id,
                &mut claim_sequence,
                one_entity_limits,
            )
            .await;
            if step == CommittedOperationStep::Completed {
                assert!(generation_rows(
                    &db,
                    scope,
                    RecordKind::SecondaryEqualityBitmap,
                    index_id,
                    generation,
                )
                .await
                .is_empty());
                db.close().await.expect("secondary test database closes");
                return;
            }
            assert_eq!(step, CommittedOperationStep::Progressed);
        }
        panic!("bounded secondary cleanup exceeded expected checkpoints");
    }

    #[tokio::test]
    async fn source_scan_stages_only_the_output_fitting_candidate_prefix() {
        let db = test_db("secondary-output-prefix-source-scan").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        for entity_id in 0..3 {
            put_source(
                &db,
                scope,
                IndexElementKind::Node,
                entity_id,
                &user_properties(&format!("prefix-{entity_id}@example.com")),
            )
            .await;
        }
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 2).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;

        assert_eq!(
            drive_one_with_limits(
                &db,
                &driver,
                operation_id,
                &mut claim_sequence,
                one_plan_output_limits(),
            )
            .await,
            CommittedOperationStep::Progressed
        );
        let operation = read_operation(&db, scope, operation_id)
            .await
            .expect("prefix-bounded operation is readable")
            .expect("prefix-bounded operation exists");
        assert!(matches!(
            operation.progress(),
            IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(
                SecondaryBuildStage::Scan(SourceScanProgress {
                    cursor: Some(_),
                    counters: OperationCounters { entities: 1, .. },
                    ..
                })
            ))
        ));
        assert_eq!(
            generation_rows(
                &db,
                scope,
                RecordKind::SecondaryEqualityBitmap,
                index_id,
                generation,
            )
            .await
            .len(),
            1
        );
        db.close().await.expect("secondary test database closes");
    }

    #[tokio::test]
    async fn exact_catch_up_does_not_conflict_with_a_different_entity_delta() {
        let db = test_db("secondary-exact-catch-up-different-entity").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let first = user_properties("first@example.com");
        put_source(&db, scope, IndexElementKind::Node, 0, &first).await;
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        let operation = drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
        let updated = user_properties("updated@example.com");
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            0,
            &first,
            &updated,
        )
        .await
        .expect("first entity records a build delta");

        let prepared = PreparedSecondaryOperationStep {
            step: PreparedSecondaryStep::Exact {
                keys: vec![IndexEntityStateKey {
                    index_id,
                    generation,
                    entity: IndexEntity {
                        kind: IndexElementKind::Node,
                        id: IndexEntityId::initial(),
                    },
                }],
            },
        };
        let catch_up = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("catch-up transaction begins");
        prepared
            .stage(&catch_up, scope, &operation, one_entity_limits())
            .await
            .expect("exact catch-up stages");

        let concurrent = user_properties("concurrent@example.com");
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            1,
            &[],
            &concurrent,
        )
        .await
        .expect("different entity mutation commits during catch-up");
        catch_up
            .commit()
            .await
            .expect("exact reads do not conflict with a different delta key");
        assert_eq!(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation,)
                .await
                .len(),
            1
        );
        db.close().await.expect("secondary test database closes");
    }

    #[tokio::test]
    async fn exact_catch_up_conflicts_with_a_concurrent_same_entity_change() {
        let db = test_db("secondary-exact-catch-up-same-entity").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let first = user_properties("first@example.com");
        put_source(&db, scope, IndexElementKind::Node, 0, &first).await;
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        let operation = drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
        let updated = user_properties("updated@example.com");
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            0,
            &first,
            &updated,
        )
        .await
        .expect("first update records a build delta");
        let prepared = PreparedSecondaryOperationStep {
            step: PreparedSecondaryStep::Exact {
                keys: vec![IndexEntityStateKey {
                    index_id,
                    generation,
                    entity: IndexEntity {
                        kind: IndexElementKind::Node,
                        id: IndexEntityId::initial(),
                    },
                }],
            },
        };
        let catch_up = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("catch-up transaction begins");
        prepared
            .stage(&catch_up, scope, &operation, one_entity_limits())
            .await
            .expect("exact catch-up stages");

        let raced = user_properties("raced@example.com");
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            0,
            &updated,
            &raced,
        )
        .await
        .expect("same entity races after catch-up reads");
        assert_eq!(
            catch_up
                .commit()
                .await
                .expect_err("stale same-entity reconciliation must conflict")
                .kind(),
            slatedb::ErrorKind::Transaction
        );
        db.close().await.expect("secondary test database closes");
    }

    #[tokio::test]
    async fn abandoned_exact_preparation_leaves_all_durable_work_recoverable() {
        let db = test_db("secondary-abandoned-exact-preparation").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let first = user_properties("first@example.com");
        put_source(&db, scope, IndexElementKind::Node, 0, &first).await;
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
        let updated = user_properties("updated@example.com");
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            0,
            &first,
            &updated,
        )
        .await
        .expect("update records one build delta");
        let prepared = PreparedSecondaryOperationStep {
            step: PreparedSecondaryStep::Exact {
                keys: vec![IndexEntityStateKey {
                    index_id,
                    generation,
                    entity: IndexEntity {
                        kind: IndexElementKind::Node,
                        id: IndexEntityId::initial(),
                    },
                }],
            },
        };
        drop(prepared);
        assert_eq!(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation,)
                .await
                .len(),
            1
        );
        assert_eq!(
            drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        assert!(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation,)
                .await
                .is_empty()
        );
        db.close().await.expect("secondary test database closes");
    }

    /// Drives one build until its durable stage satisfies `reached`.
    async fn drive_until_stage(
        db: &Db,
        driver: &SecondaryIndexDriver,
        operation_id: IndexOperationId,
        claim_sequence: &mut u64,
        reached: fn(&SecondaryBuildStage) -> bool,
    ) {
        for _ in 0..8 {
            if reached(&build_stage(db, operation_id).await) {
                return;
            }
            assert_eq!(
                drive_one(db, driver, operation_id, claim_sequence).await,
                CommittedOperationStep::Progressed
            );
        }
        panic!("secondary build did not reach the expected stage")
    }

    /// Returns the durable build stage of one operation.
    async fn build_stage(db: &Db, operation_id: IndexOperationId) -> SecondaryBuildStage {
        let operation = read_operation(db, DataScope::LegacyUnscoped, operation_id)
            .await
            .expect("secondary operation is readable")
            .expect("secondary operation exists");
        let IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(stage)) =
            operation.progress()
        else {
            panic!("secondary build retains constructing progress");
        };
        stage.clone()
    }

    /// Asserts an Active generation holds exactly the indexed values of
    /// `sources`, with no build delta or applied-state row left behind.
    async fn assert_generation_equals_source(
        db: &Db,
        scope: DataScope,
        definition: &ValidatedDynamicIndexDefinition,
        index_id: IndexId,
        generation: IndexGenerationId,
        sources: &BTreeMap<u64, Vec<Property>>,
    ) {
        assert!(matches!(
            read_index(db, scope, definition).await.state(),
            IndexStateV2::Active { .. }
        ));
        for kind in [RecordKind::BuildDelta, RecordKind::AppliedState] {
            assert!(
                generation_rows(db, scope, kind, index_id, generation)
                    .await
                    .is_empty(),
                "{kind:?} rows outlive activation"
            );
        }
        let ValidatedDynamicIndexDefinition::Secondary(secondary) = definition else {
            unreachable!("secondary fixture is type-checked")
        };
        let mut expected = BTreeMap::<Bytes, BTreeSet<u64>>::new();
        for (&entity_id, properties) in sources {
            let entity = IndexEntityId::new(entity_id);
            let Some(value) = canonical_value(secondary, properties, entity)
                .expect("fixture source values are indexable")
            else {
                continue;
            };
            let key = secondary_entry_key(scope, index_id, generation, secondary, value, entity)
                .expect("fixture entry key validates");
            expected.entry(key).or_default().insert(entity_id);
        }
        let mut actual = BTreeMap::<Bytes, BTreeSet<u64>>::new();
        if definition_uses_equality_bitmap(secondary) {
            for (key, value) in generation_rows(
                db,
                scope,
                RecordKind::SecondaryEqualityBitmap,
                index_id,
                generation,
            )
            .await
            {
                let ids = SecondaryEqualityBitmapValue::decode(&value)
                    .expect("generation bitmap decodes")
                    .into_ids();
                if !ids.is_empty() {
                    actual.insert(key, ids.iter().collect());
                }
            }
        } else {
            for (key, value) in
                generation_rows(db, scope, RecordKind::SecondaryEntry, index_id, generation).await
            {
                let owner = decode_secondary_entry_value(
                    index_id,
                    generation,
                    definition_lane(secondary),
                    &value,
                )
                .expect("generation entry decodes");
                actual.entry(key).or_default().insert(owner.get());
            }
        }
        assert_eq!(actual, expected, "the generation diverged from its source");
    }

    /// Writes before every step used to send each gated step back to
    /// catch-up. Each step now drains the deltas it observes, so the build
    /// activates within a fixed number of steps for every lane.
    #[tokio::test]
    async fn builds_activate_while_a_fresh_write_precedes_every_step() {
        for (ordinal, definition) in [
            SecondaryIndexDefinition::node_equality("User", "email"),
            SecondaryIndexDefinition::node_unique_equality("User", "email"),
            SecondaryIndexDefinition::edge_unique_equality("User", "email"),
            SecondaryIndexDefinition::node_range("User", "email"),
        ]
        .into_iter()
        .enumerate()
        {
            let definition = validated(definition.expect("test definition is valid"));
            let kind = definition.identity().element_kind();
            let db = build_test_db(
                &format!("secondary-sustained-writes-{ordinal}"),
                &definition,
            )
            .await;
            let scope = DataScope::LegacyUnscoped;
            let mut sources = BTreeMap::new();
            for entity_id in 0..4 {
                let properties = user_properties(&format!("seed-{entity_id}@example.com"));
                put_source(&db, scope, kind, entity_id, &properties).await;
                sources.insert(entity_id, properties);
            }
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 3).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;

            let mut activated = false;
            for step in 0_u64..12 {
                let inserted = 4 + step;
                let properties = user_properties(&format!("inserted-{step}@example.com"));
                mutate_source(&db, &driver, scope, kind, inserted, &[], &properties)
                    .await
                    .expect("insert records a build delta");
                sources.insert(inserted, properties);
                let updated = step % 4;
                let after = user_properties(&format!("updated-{step}@example.com"));
                mutate_source(
                    &db,
                    &driver,
                    scope,
                    kind,
                    updated,
                    &sources[&updated],
                    &after,
                )
                .await
                .expect("update records a build delta");
                sources.insert(updated, after);
                match drive_one(&db, &driver, operation_id, &mut claim_sequence).await {
                    CommittedOperationStep::Progressed => {}
                    CommittedOperationStep::Completed => {
                        activated = true;
                        break;
                    }
                    step @ (CommittedOperationStep::TransientFailure
                    | CommittedOperationStep::Blocked) => {
                        panic!("sustained writes must not block the build: {step:?}")
                    }
                }
            }
            assert!(
                activated,
                "{definition:?} must activate while every step follows a write"
            );
            let after = user_properties("after-activation@example.com");
            mutate_source(&db, &driver, scope, kind, 0, &sources[&0], &after)
                .await
                .expect("an Active update maintains its entry");
            sources.insert(0, after);
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Writes before every step, in every stage, spread over the keyspace on
    /// both sides of wherever the drains are: after every step each pending
    /// delta behind the ledger's scan is among its keys, observations stop
    /// scanning once they have read the prefix, a restart that loses the
    /// ledger falls back to one full scan, activation drops the ledger, and
    /// the generation equals its source.
    #[tokio::test]
    async fn the_ledger_holds_every_pending_delta_behind_its_scan_through_a_restart() {
        for (ordinal, definition) in [
            SecondaryIndexDefinition::node_equality("User", "email"),
            SecondaryIndexDefinition::node_unique_equality("User", "email"),
            SecondaryIndexDefinition::edge_unique_equality("User", "email"),
            SecondaryIndexDefinition::node_range("User", "email"),
        ]
        .into_iter()
        .enumerate()
        {
            // Hundreds of commits: flush every millisecond rather than wait
            // out SlateDB's 100 ms default on each.
            let db = Db::builder(
                format!("secondary-ledger-invariant-{ordinal}"),
                Arc::new(InMemory::new()),
            )
            .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
            .with_settings(slatedb::Settings {
                flush_interval: Some(Duration::from_millis(1)),
                ..slatedb::Settings::default()
            })
            .build()
            .await
            .expect("secondary test database opens");
            bootstrap_writer(&db)
                .await
                .expect("secondary test database bootstraps V2 metadata");
            let scope = DataScope::LegacyUnscoped;
            let definition = validated(definition.expect("test definition is valid"));
            let kind = definition.identity().element_kind();
            if kind == IndexElementKind::Edge {
                crate::index_lifecycle::dropped::admit_fixture(&db).await;
            }
            let seeded = 24_u64;
            let mut sources = BTreeMap::new();
            for entity_id in 0..seeded {
                let properties = user_properties(&format!("seed-{entity_id}@example.com"));
                put_source(&db, scope, kind, entity_id, &properties).await;
                sources.insert(entity_id, properties);
            }
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, seeded - 1).await;
            let ledger = delta_ledger::DeltaGeneration {
                scope,
                index_id,
                generation,
            };
            let generous = 8 * 1024 * 1024;
            let limits = batch_limits(2, generous, 4096, generous);
            let mut driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            let mut written_in = BTreeSet::new();
            let mut stopped_scanning = false;
            let mut completed = false;
            for step in 0_u64..1_000 {
                if step < 150 {
                    written_in.insert(match build_stage(&db, operation_id).await {
                        SecondaryBuildStage::Scan(_) => "scan",
                        SecondaryBuildStage::CatchUp(_) => "catch-up",
                        SecondaryBuildStage::Validate(_) => "validate",
                        SecondaryBuildStage::Activate(_) => "activate",
                    });
                    let mut updated = vec![(step * 7) % seeded];
                    if step < 50 {
                        let inserted = seeded + step;
                        let properties = user_properties(&format!("inserted-{step}@example.com"));
                        mutate_source(&db, &driver, scope, kind, inserted, &[], &properties)
                            .await
                            .expect("an insert records a build delta");
                        sources.insert(inserted, properties);
                        updated.push(seeded - 1 - step % seeded);
                    }
                    for entity_id in updated {
                        let after =
                            user_properties(&format!("updated-{step}-{entity_id}@example.com"));
                        mutate_source(
                            &db,
                            &driver,
                            scope,
                            kind,
                            entity_id,
                            &sources[&entity_id],
                            &after,
                        )
                        .await
                        .expect("an update records a build delta");
                        sources.insert(entity_id, after);
                    }
                }
                if step == 30 {
                    // A restarted process has no ledger.
                    driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
                }
                match drive_one_with_limits(&db, &driver, operation_id, &mut claim_sequence, limits)
                    .await
                {
                    CommittedOperationStep::Progressed => {}
                    CommittedOperationStep::Completed => {
                        completed = true;
                        break;
                    }
                    step @ (CommittedOperationStep::TransientFailure
                    | CommittedOperationStep::Blocked) => {
                        panic!("writes must not stop the build: {step:?}")
                    }
                }
                let Some((keys, unobserved)) = driver.scope_gates.delta_ledgers().snapshot(ledger)
                else {
                    continue;
                };
                stopped_scanning |= unobserved.is_none();
                for (key, _) in
                    generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation).await
                {
                    let behind = match &unobserved {
                        None => true,
                        Some(Bound::Unbounded) => false,
                        Some(Bound::Included(start)) => key < *start,
                        Some(Bound::Excluded(start)) => key <= *start,
                    };
                    assert!(
                        !behind || keys.contains(&key),
                        "{definition:?} step {step}: a pending delta behind the scan is missing \
                         from the ledger"
                    );
                }
            }
            assert!(completed, "{definition:?} activates");
            assert_eq!(
                written_in,
                BTreeSet::from(["activate", "catch-up", "scan", "validate"]),
                "{definition:?}: writes precede steps of every stage"
            );
            assert!(
                stopped_scanning,
                "{definition:?}: observations stop scanning once they have read the prefix"
            );
            assert_eq!(
                driver.scope_gates.delta_ledgers().snapshot(ledger),
                None,
                "{definition:?}: activation drops the ledger"
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A delta committed behind the ledger without a record breaks the
    /// writer contract; test builds catch it at activation instead of
    /// activating an index that misses the write.
    #[tokio::test]
    #[should_panic(expected = "activation left build deltas no writer recorded")]
    async fn activation_rejects_a_delta_no_writer_recorded() {
        let db = test_db("secondary-ledger-unrecorded").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let ValidatedDynamicIndexDefinition::Secondary(secondary) = &definition else {
            panic!("a secondary definition");
        };
        let seeded = user_properties("seed-0@example.com");
        put_source(&db, scope, IndexElementKind::Node, 0, &seeded).await;
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 3).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        drive_until_stage(&db, &driver, operation_id, &mut claim_sequence, |stage| {
            matches!(stage, SecondaryBuildStage::Validate(_))
        })
        .await;
        assert_eq!(
            drive_one(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Progressed
        );
        let entity = IndexEntity {
            kind: IndexElementKind::Node,
            id: IndexEntityId::new(0),
        };
        db.put(
            scoped_index_key(
                scope,
                ScopedKey::BuildDelta(IndexEntityStateKey {
                    index_id,
                    generation,
                    entity,
                }),
            ),
            encode_build_delta(&CoalescedBuildDeltaValue {
                index_id,
                generation,
                entity_kind: entity.kind,
                entity_id: entity.id,
                state: CoalescedBuildDeltaState::SecondaryBefore(
                    canonical_value(secondary, &seeded, entity.id)
                        .ok()
                        .flatten(),
                ),
            }),
        )
        .await
        .expect("the unrecorded delta commits");
        put_source(
            &db,
            scope,
            IndexElementKind::Node,
            0,
            &user_properties("moved@example.com"),
        )
        .await;
        drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await;
    }

    /// Activation's complete observation, taken under the lifecycle
    /// permit, survives its ledger being evicted by other scopes' writers
    /// after it verified one chunk: it reads every pending delta, and the
    /// generation activates equal to its source. Before, it took the one
    /// chunk for the whole backlog and activated with the rest unreconciled.
    #[tokio::test]
    async fn activation_reconciles_every_delta_when_its_ledger_is_evicted_mid_observation() {
        let db = test_db("secondary-ledger-evicted-at-activation").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        // More pending deltas than one verification chunk.
        let entities = 1_100_u64;
        let mut sources = (0..entities)
            .map(|entity_id| {
                (
                    entity_id,
                    user_properties(&format!("seed-{entity_id}@example.com")),
                )
            })
            .collect::<BTreeMap<_, _>>();
        let seed = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("the seed begins");
        for (&entity_id, properties) in &sources {
            seed.put(
                source_key(scope, IndexElementKind::Node, entity_id),
                encode_properties(properties),
            )
            .expect("the source row stages");
            crate::index_lifecycle::label_source::testing::stage_member(
                &seed,
                scope,
                IndexElementKind::Node,
                "User",
                entity_id,
            )
            .await;
        }
        seed.commit().await.expect("sources are seeded");
        let (operation_id, index_id, generation) =
            create_build(&db, scope, &definition, entities - 1).await;
        let ledger = delta_ledger::DeltaGeneration {
            scope,
            index_id,
            generation,
        };
        let generous = 64 * 1024 * 1024;
        let limits = batch_limits(4096, generous, 1 << 16, generous);
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        for _ in 0..16 {
            if matches!(
                build_stage(&db, operation_id).await,
                SecondaryBuildStage::Activate(_)
            ) {
                break;
            }
            assert_eq!(
                drive_one_with_limits(&db, &driver, operation_id, &mut claim_sequence, limits)
                    .await,
                CommittedOperationStep::Progressed
            );
        }
        assert!(matches!(
            build_stage(&db, operation_id).await,
            SecondaryBuildStage::Activate(_)
        ));

        // One write moves every entity, so every one has a pending delta.
        let transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("the write begins");
        let mutations = load_mutation_set(&transaction, scope)
            .await
            .expect("the mutation set loads");
        let mut staged = delta_ledger::StagedBuildDeltas::default();
        for entity_id in 0..entities {
            let after = user_properties(&format!("moved-{entity_id}@example.com"));
            staged.append(
                maintain_entity(
                    &transaction,
                    scope,
                    &mutations,
                    IndexElementKind::Node,
                    entity_id,
                    &sources[&entity_id],
                    &after,
                )
                .await
                .expect("the write maintains the building index"),
            );
            transaction
                .put(
                    source_key(scope, IndexElementKind::Node, entity_id),
                    encode_properties(&after),
                )
                .expect("the source write stages");
            sources.insert(entity_id, after);
        }
        transaction.commit().await.expect("the write commits");
        let ledgers = driver.scope_gates.delta_ledgers();
        ledgers.record(staged);
        // Activation's first observation then reads the deltas by scanning,
        // so the first chunk it verifies is the complete observation's.
        ledgers.forget(ledger);
        *ledgers.evict_after_chunk.lock() = Some(ledger);

        assert_eq!(
            drive_one_with_limits(&db, &driver, operation_id, &mut claim_sequence, limits).await,
            CommittedOperationStep::Completed
        );
        assert_eq!(
            *ledgers.evict_after_chunk.lock(),
            None,
            "the ledger was evicted mid-observation"
        );
        assert_generation_equals_source(&db, scope, &definition, index_id, generation, &sources)
            .await;
        db.close().await.expect("secondary test database closes");
    }

    /// Aborting a build drops its ledger along with its rows.
    #[tokio::test]
    async fn aborting_a_build_drops_its_ledger() {
        let db = test_db("secondary-ledger-abort").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        for entity_id in 0..4 {
            let properties = user_properties(&format!("seed-{entity_id}@example.com"));
            put_source(&db, scope, IndexElementKind::Node, entity_id, &properties).await;
        }
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 3).await;
        let ledger = delta_ledger::DeltaGeneration {
            scope,
            index_id,
            generation,
        };
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            0,
            &user_properties("seed-0@example.com"),
            &user_properties("moved@example.com"),
        )
        .await
        .expect("an update records a build delta");
        assert_eq!(
            drive_one(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Progressed
        );
        assert!(driver
            .scope_gates
            .delta_ledgers()
            .snapshot(ledger)
            .is_some());
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            1,
            &user_properties("seed-1@example.com"),
            &user_properties("moved-again@example.com"),
        )
        .await
        .expect("an update records a build delta");
        crate::index_lifecycle::outbox::abort_operation(&db, scope, operation_id)
            .await
            .expect("the build aborts");
        assert_eq!(
            drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        assert_eq!(driver.scope_gates.delta_ledgers().snapshot(ledger), None);
        assert!(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation)
                .await
                .is_empty()
        );
        db.close().await.expect("secondary test database closes");
    }

    /// Reproduces a writer committing while each gated step waits for the
    /// scope permit, so every gated step observes a fresh delta. The step
    /// drains it under the gate and advances instead of returning to
    /// catch-up. Validation fences no writer here, so its step may finish
    /// before the write, which the next step then observes.
    #[tokio::test]
    async fn gated_steps_drain_the_write_they_waited_for() {
        for (ordinal, definition) in [
            SecondaryIndexDefinition::node_equality("User", "email"),
            SecondaryIndexDefinition::node_unique_equality("User", "email"),
            SecondaryIndexDefinition::edge_unique_equality("User", "email"),
        ]
        .into_iter()
        .enumerate()
        {
            let definition = validated(definition.expect("test definition is valid"));
            let kind = definition.identity().element_kind();
            let db = build_test_db(
                &format!("secondary-gated-write-window-{ordinal}"),
                &definition,
            )
            .await;
            let scope = DataScope::LegacyUnscoped;
            let mut sources = BTreeMap::new();
            for entity_id in 0..4 {
                let properties = user_properties(&format!("seed-{entity_id}@example.com"));
                put_source(&db, scope, kind, entity_id, &properties).await;
                sources.insert(entity_id, properties);
            }
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 3).await;
            let gates = Arc::new(IndexScopeGates::default());
            let driver = SecondaryIndexDriver::new(Arc::clone(&gates));
            let mut claim_sequence = 1;
            drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;

            let mut activated = false;
            for step in 0_u64..8 {
                let fences = !matches!(
                    build_stage(&db, operation_id).await,
                    SecondaryBuildStage::Validate(_)
                );
                let in_flight = gates.mutation_permit(scope).await;
                let pending = drive_one(&db, &driver, operation_id, &mut claim_sequence);
                tokio::pin!(pending);
                let early = tokio::time::timeout(Duration::from_millis(50), &mut pending).await;
                if fences {
                    assert!(
                        early.is_err(),
                        "catch-up and activation wait for the in-flight write"
                    );
                }
                let inserted = 4 + step;
                let properties = user_properties(&format!("waited-{step}@example.com"));
                mutate_source(&db, &driver, scope, kind, inserted, &[], &properties)
                    .await
                    .expect("the in-flight write commits while the step waits");
                sources.insert(inserted, properties);
                drop(in_flight);
                let step = match early {
                    Ok(step) => step,
                    Err(_) => tokio::time::timeout(Duration::from_secs(5), pending)
                        .await
                        .expect("the step acquires the gate once the write commits"),
                };
                match step {
                    CommittedOperationStep::Progressed => {}
                    CommittedOperationStep::Completed => {
                        activated = true;
                        break;
                    }
                    step @ (CommittedOperationStep::TransientFailure
                    | CommittedOperationStep::Blocked) => {
                        panic!("a drained write must not block the build: {step:?}")
                    }
                }
            }
            assert!(
                activated,
                "{definition:?} must activate while each step waits for a write"
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A crash inside a gated step loses its uncommitted transaction and,
    /// at most, the commits whose WAL upload had not landed. Before every
    /// step a durable write lands; the step then runs the production claim,
    /// preparation, and gate, and is dropped once it has staged, with the
    /// database dropped unclosed. The claim and the drains under the gate do
    /// not wait for their WAL upload: on alternate pairs of crashes the
    /// upload lands first, and every delta, applied row, and entry is as the
    /// drains left them, or it never lands, and they are as the last durable
    /// write left them, with the operation back at its last durable record.
    /// Either way the next step, from another writer epoch, still advances
    /// the build until it activates equal to its source.
    #[tokio::test]
    async fn sustained_writes_converge_across_a_crash_inside_every_gated_step() {
        use helix_db_testkit::gated_wal::GatedWalStore;

        for element in [IndexElementKind::Node, IndexElementKind::Edge] {
            let mut store = Arc::new(GatedWalStore::default());
            let path = "secondary-sustained-writes-crash";
            let open = |store: &Arc<GatedWalStore>| {
                Db::builder(
                    path,
                    Arc::clone(store) as Arc<dyn slatedb::object_store::ObjectStore>,
                )
                .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
                .build()
            };
            let mut db = open(&store).await.expect("crash test database opens");
            bootstrap_writer(&db)
                .await
                .expect("crash test database bootstraps");
            if element == IndexElementKind::Edge {
                crate::index_lifecycle::dropped::admit_fixture(&db).await;
            }
            let scope = DataScope::LegacyUnscoped;
            let definition = unique_definition(element);
            let mut sources = BTreeMap::new();
            for entity_id in 0..4 {
                let properties = user_properties(&format!("seed-{entity_id}@example.com"));
                put_source(&db, scope, element, entity_id, &properties).await;
                sources.insert(entity_id, properties);
            }
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 3).await;
            let mut driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
            // The crashed steps run as a process the later steps do not share.
            let crashed_epoch =
                WriterEpoch::from_bytes([0x5C; 16]).expect("writer epoch is non-nil");

            let mut activated = false;
            for step in 0_u64..12 {
                let inserted = 4 + step;
                let properties = user_properties(&format!("inserted-{step}@example.com"));
                mutate_source(&db, &driver, scope, element, inserted, &[], &properties)
                    .await
                    .expect("insert records a build delta");
                sources.insert(inserted, properties);
                let updated = step % 4;
                let after = user_properties(&format!("updated-{step}@example.com"));
                mutate_source(
                    &db,
                    &driver,
                    scope,
                    element,
                    updated,
                    &sources[&updated],
                    &after,
                )
                .await
                .expect("update records a build delta");
                sources.insert(updated, after);
                // The writes above are durable; on lost-tail crashes nothing
                // after them is.
                let tail_lost = (step / 2) % 2 == 1;
                let mut durable_rows = Vec::new();
                for kind in [
                    RecordKind::BuildDelta,
                    RecordKind::AppliedState,
                    RecordKind::SecondaryEntry,
                ] {
                    durable_rows
                        .push(generation_rows(&db, scope, kind, index_id, generation).await);
                }
                let pause =
                    crate::index_lifecycle::outbox::step_pause::StepPause::arm(&db, |progress| {
                        matches!(
                            progress,
                            IndexOperationProgress::SecondaryBuild(
                                SecondaryBuildProgress::Constructing(
                                    SecondaryBuildStage::CatchUp(_)
                                        | SecondaryBuildStage::Validate(_)
                                        | SecondaryBuildStage::Activate(_)
                                )
                            )
                        )
                    });
                let OperationPointerObservation::Eligible(eligible) =
                    observe_operation_pointer(&db, operation_id, crashed_epoch, NOW_MILLIS)
                        .await
                        .expect("operation pointer is readable")
                else {
                    panic!("the next gated step is eligible");
                };
                let claimed = claim_operation(
                    &db,
                    &eligible,
                    crashed_epoch,
                    ClaimSequence::new(claim_sequence).expect("claim sequence is non-zero"),
                    NOW_MILLIS,
                    ClaimPermission::Normal,
                )
                .await
                .expect("the crashing claim succeeds")
                .expect("exact queued revision is claimable");
                claim_sequence += 1;
                // A gated step uploads everything applied before it takes its
                // gate, so only what it commits under the gate can be lost.
                db.flush().await.expect("the claim uploads");
                let durable_operation = read_operation(&db, scope, operation_id)
                    .await
                    .expect("operation is readable");
                if tail_lost {
                    store.hold();
                }
                let lifecycle_rows = {
                    let crashing = execute_claimed_step(
                        &db,
                        &claimed,
                        &driver,
                        SearchIndexBackfillLimits::default().batch(),
                        NOW_MILLIS,
                    );
                    tokio::pin!(crashing);
                    tokio::select! {
                        () = pause.reached() => {}
                        outcome = &mut crashing => {
                            panic!("the gated step committed before its crash: {outcome:?}")
                        }
                    }
                    // Drains the step committed under its gate before its own
                    // transaction are applied; that transaction is not.
                    let mut committed = Vec::new();
                    for kind in [
                        RecordKind::BuildDelta,
                        RecordKind::AppliedState,
                        RecordKind::SecondaryEntry,
                    ] {
                        committed
                            .push(generation_rows(&db, scope, kind, index_id, generation).await);
                    }
                    if !tail_lost {
                        db.flush().await.expect("the applied drains upload");
                    }
                    committed
                    // The held step and its staged transaction die here.
                };
                drop(pause);
                drop(db);
                // Uploads the crashed process held never land.
                store = Arc::new(store.restarted());
                db = open(&store)
                    .await
                    .expect("crash test database reopens after the crash");
                // A crashed process loses its delta ledgers; every other step
                // whose drains survived continues with the ledgers its failed
                // step left. A lost WAL tail means the process died, so its
                // ledgers always go with it.
                if step % 2 == 0 || tail_lost {
                    driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
                }
                let mut recovered = Vec::new();
                for kind in [
                    RecordKind::BuildDelta,
                    RecordKind::AppliedState,
                    RecordKind::SecondaryEntry,
                ] {
                    recovered.push(generation_rows(&db, scope, kind, index_id, generation).await);
                }
                if tail_lost {
                    assert_eq!(
                        recovered, durable_rows,
                        "a lost WAL tail takes every drain after the last durable write"
                    );
                    assert_eq!(
                        read_operation(&db, scope, operation_id)
                            .await
                            .expect("operation is readable"),
                        durable_operation,
                        "a lost WAL tail leaves the operation at its uploaded claim"
                    );
                } else {
                    assert_eq!(
                        recovered, lifecycle_rows,
                        "an uncommitted step transaction leaves no trace"
                    );
                }

                match drive_one(&db, &driver, operation_id, &mut claim_sequence).await {
                    CommittedOperationStep::Progressed => {}
                    CommittedOperationStep::Completed => {
                        activated = true;
                        break;
                    }
                    step @ (CommittedOperationStep::TransientFailure
                    | CommittedOperationStep::Blocked) => {
                        panic!("a recovered build must not stop under writes: {step:?}")
                    }
                }
            }
            assert!(activated, "the build must activate across crashes");
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("crash test database closes");
        }
    }

    /// A gated step uploads the build's unflushed tail before it fences
    /// anyone. Progressed steps and claims commit without waiting for their
    /// WAL upload, and activation's completion waits for every lower
    /// sequence; taking the lifecycle permit first would hold writers and
    /// planning through that whole upload. Here the upload is held while the
    /// activation's claim is unflushed: writers and planning still get their
    /// permits, and the activation completes once the upload lands.
    #[tokio::test]
    async fn activation_fences_nobody_while_earlier_commits_upload() {
        use helix_db_testkit::gated_wal::GatedWalStore;

        let store = Arc::new(GatedWalStore::default());
        let db = Db::builder(
            "secondary-activation-tail-upload",
            Arc::clone(&store) as Arc<dyn slatedb::object_store::ObjectStore>,
        )
        .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
        .build()
        .await
        .expect("activation test database opens");
        bootstrap_writer(&db)
            .await
            .expect("activation test database bootstraps");
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email").expect("test definition"),
        );
        let mut sources = BTreeMap::new();
        for entity_id in 0..4 {
            let properties = user_properties(&format!("seed-{entity_id}@example.com"));
            put_source(&db, scope, IndexElementKind::Node, entity_id, &properties).await;
            sources.insert(entity_id, properties);
        }
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 3).await;
        let gates = Arc::new(IndexScopeGates::default());
        let driver = SecondaryIndexDriver::new(Arc::clone(&gates));
        let mut claim_sequence = 1;
        drive_until_stage(&db, &driver, operation_id, &mut claim_sequence, |stage| {
            matches!(stage, SecondaryBuildStage::Activate(_))
        })
        .await;

        store.hold();
        let activation = drive_one(&db, &driver, operation_id, &mut claim_sequence);
        tokio::pin!(activation);
        // Long enough for the step to reach the upload it waits for.
        let outcome = tokio::time::timeout(Duration::from_millis(500), &mut activation).await;
        assert!(
            outcome.is_err(),
            "activation completed before its upload: {outcome:?}"
        );
        let wait = Duration::from_secs(1);
        drop(
            tokio::time::timeout(wait, gates.mutation_permit(scope))
                .await
                .expect("writers run while the tail uploads"),
        );
        drop(
            tokio::time::timeout(wait, gates.catalog_permit(scope))
                .await
                .expect("planning runs while the tail uploads"),
        );
        store.release();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), activation)
                .await
                .expect("activation completes once the upload lands"),
            CommittedOperationStep::Completed
        );
        assert_generation_equals_source(&db, scope, &definition, index_id, generation, &sources)
            .await;
        db.close().await.expect("activation test database closes");
    }

    /// An activation forces the upload of its completion rather than waiting
    /// for the next WAL flush tick, so it holds its lifecycle permit only for
    /// its own work and that upload. With a tick far longer than the bound
    /// here, a completion that waited for it would not finish in time.
    #[tokio::test]
    async fn activation_forces_its_upload_instead_of_waiting_for_the_flush_tick() {
        let store = Arc::new(InMemory::new());
        let path = "secondary-activation-forced-upload";
        let open = |interval| {
            Db::builder(
                path,
                Arc::clone(&store) as Arc<dyn slatedb::object_store::ObjectStore>,
            )
            .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
            .with_settings(slatedb::Settings {
                flush_interval: Some(interval),
                ..slatedb::Settings::default()
            })
            .build()
        };
        let db = open(Duration::from_millis(1))
            .await
            .expect("activation test database opens");
        bootstrap_writer(&db)
            .await
            .expect("activation test database bootstraps");
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email").expect("test definition"),
        );
        let mut sources = BTreeMap::new();
        for entity_id in 0..4 {
            let properties = user_properties(&format!("seed-{entity_id}@example.com"));
            put_source(&db, scope, IndexElementKind::Node, entity_id, &properties).await;
            sources.insert(entity_id, properties);
        }
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 3).await;
        let mut claim_sequence = 1;
        drive_until_stage(
            &db,
            &SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default())),
            operation_id,
            &mut claim_sequence,
            |stage| matches!(stage, SecondaryBuildStage::Activate(_)),
        )
        .await;
        db.close().await.expect("activation test database closes");

        let db = open(Duration::from_secs(60))
            .await
            .expect("activation test database reopens with a long flush tick");
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        assert_eq!(
            tokio::time::timeout(
                Duration::from_secs(10),
                drive_one(&db, &driver, operation_id, &mut claim_sequence),
            )
            .await
            .expect("activation does not wait for the flush tick"),
            CommittedOperationStep::Completed
        );
        assert_generation_equals_source(&db, scope, &definition, index_id, generation, &sources)
            .await;
        db.close().await.expect("activation test database closes");
    }

    /// Writes inside the scanned range commit while a source batch is held
    /// between staging and commit. The batch was read outside the step's
    /// serializable transaction, so a non-unique step still commits on its
    /// first attempt. A unique step conflicts with the claiming writes to the
    /// entities it read (see [`release_while_building`]) and retries. Either
    /// way each write's delta carries its change into the generation.
    #[tokio::test]
    async fn source_scan_commits_through_writes_to_its_range() {
        for (ordinal, definition) in [
            SecondaryIndexDefinition::node_equality("User", "email"),
            SecondaryIndexDefinition::node_unique_equality("User", "email"),
            SecondaryIndexDefinition::edge_unique_equality("User", "email"),
            SecondaryIndexDefinition::node_range("User", "email"),
        ]
        .into_iter()
        .enumerate()
        {
            let definition = validated(definition.expect("test definition is valid"));
            let kind = definition.identity().element_kind();
            let db = build_test_db(
                &format!("secondary-scan-window-writes-{ordinal}"),
                &definition,
            )
            .await;
            let scope = DataScope::LegacyUnscoped;
            let mut sources = BTreeMap::new();
            for entity_id in 0..4 {
                let properties = user_properties(&format!("seed-{entity_id}@example.com"));
                put_source(&db, scope, kind, entity_id, &properties).await;
                sources.insert(entity_id, properties);
            }
            // Leased IDs 4..=7 lie inside the source bound without rows yet.
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 7).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            let pause =
                crate::index_lifecycle::outbox::step_pause::StepPause::arm(&db, |progress| {
                    matches!(
                        progress,
                        IndexOperationProgress::SecondaryBuild(
                            SecondaryBuildProgress::Constructing(SecondaryBuildStage::Scan(
                                SourceScanProgress { cursor: None, .. }
                            ))
                        )
                    )
                });
            let committed = {
                let step = drive_one(&db, &driver, operation_id, &mut claim_sequence);
                tokio::pin!(step);
                tokio::select! {
                    () = pause.reached() => {}
                    outcome = &mut step => panic!("the scan committed before its pause: {outcome:?}"),
                }
                let updated = user_properties("updated-1@example.com");
                mutate_source(&db, &driver, scope, kind, 1, &sources[&1], &updated)
                    .await
                    .expect("a scanned entity updates while the scan is held");
                sources.insert(1, updated);
                mutate_source(&db, &driver, scope, kind, 2, &sources[&2], &[])
                    .await
                    .expect("a scanned entity is deleted while the scan is held");
                sources.remove(&2);
                let inserted = user_properties("inserted-5@example.com");
                mutate_source(&db, &driver, scope, kind, 5, &[], &inserted)
                    .await
                    .expect("an entity inside the source bound is inserted while the scan is held");
                sources.insert(5, inserted);
                pause.release();

                step.await
            };
            let ValidatedDynamicIndexDefinition::Secondary(secondary) = &definition else {
                unreachable!("secondary fixture is type-checked")
            };
            if secondary.unique() {
                assert_eq!(
                    committed,
                    CommittedOperationStep::TransientFailure,
                    "a unique scan conflicts with the claiming writes and retries"
                );
            } else {
                assert_eq!(committed, CommittedOperationStep::Progressed);
                assert_eq!(pause.stagings(), 1, "the scan commits on its first attempt");
                assert!(matches!(
                    build_stage(&db, operation_id).await,
                    SecondaryBuildStage::CatchUp(_)
                ));
            }
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Batch limits whose single-vector cap equals the transaction's.
    fn batch_limits(
        entities: usize,
        input_bytes: u64,
        output_operations: u64,
        output_bytes: u64,
    ) -> SearchIndexBatchLimits {
        SearchIndexBatchLimits::try_new(
            std::num::NonZeroUsize::new(entities).expect("entity limit is positive"),
            NonZeroU64::new(input_bytes).expect("input limit is positive"),
            NonZeroU64::new(output_operations).expect("operation limit is positive"),
            NonZeroU64::new(output_bytes).expect("output limit is positive"),
            NonZeroU64::new(output_bytes).expect("output limit is positive"),
        )
        .expect("test limits are internally consistent")
    }

    /// A source row a scan blocks on is read through its serializable
    /// transaction, so a repair that commits inside the step's window makes
    /// the step lose its commit rather than record a stale durable blocker.
    /// Each case repairs a different guarded row: an oversized input row, a
    /// row that does not decode, a value the index cannot hold, a plan larger
    /// than the output budget, and either owner of a duplicate.
    #[tokio::test]
    async fn a_scan_blocker_repaired_inside_the_step_window_retries() {
        enum Broken {
            Properties(Vec<Property>),
            Bytes(Bytes),
        }

        let equality = || {
            validated(
                SecondaryIndexDefinition::node_equality("User", "email")
                    .expect("equality definition"),
            )
        };
        let long = user_properties(&format!("{}@example.com", "x".repeat(600)));
        let duplicate = user_properties("duplicate@example.com");
        let cases = [
            (
                "oversized input row",
                equality(),
                batch_limits(1024, 512, 4096, 1024 * 1024),
                vec![(0, Broken::Properties(long.clone()))],
                0,
            ),
            (
                "undecodable row",
                equality(),
                SearchIndexBackfillLimits::default().batch(),
                vec![(0, Broken::Bytes(Bytes::from_static(b"malformed")))],
                0,
            ),
            (
                "unsupported value",
                validated(
                    SecondaryIndexDefinition::node_range("User", "email")
                        .expect("range definition"),
                ),
                SearchIndexBackfillLimits::default().batch(),
                vec![(
                    0,
                    Broken::Properties(vec![
                        Property::string("$label", "User"),
                        Property::new("email", PropertyValue::Bool(true)),
                    ]),
                )],
                0,
            ),
            (
                "oversized output plan",
                equality(),
                batch_limits(1024, 1024 * 1024, 4096, 400),
                vec![(0, Broken::Properties(long))],
                0,
            ),
            (
                "first owner of a duplicate",
                unique_definition(IndexElementKind::Node),
                SearchIndexBackfillLimits::default().batch(),
                vec![
                    (0, Broken::Properties(duplicate.clone())),
                    (1, Broken::Properties(duplicate.clone())),
                ],
                0,
            ),
            (
                "second owner of a duplicate",
                unique_definition(IndexElementKind::Node),
                SearchIndexBackfillLimits::default().batch(),
                vec![
                    (0, Broken::Properties(duplicate.clone())),
                    (1, Broken::Properties(duplicate.clone())),
                ],
                1,
            ),
            (
                "first owner of an edge duplicate",
                unique_definition(IndexElementKind::Edge),
                SearchIndexBackfillLimits::default().batch(),
                vec![
                    (0, Broken::Properties(duplicate.clone())),
                    (1, Broken::Properties(duplicate.clone())),
                ],
                0,
            ),
            (
                "second owner of an edge duplicate",
                unique_definition(IndexElementKind::Edge),
                SearchIndexBackfillLimits::default().batch(),
                vec![
                    (0, Broken::Properties(duplicate.clone())),
                    (1, Broken::Properties(duplicate)),
                ],
                1,
            ),
        ];
        for (ordinal, (case, definition, limits, rows, repaired)) in cases.into_iter().enumerate() {
            let kind = definition.identity().element_kind();
            let db = build_test_db(
                &format!("secondary-scan-blocker-window-{ordinal}"),
                &definition,
            )
            .await;
            let scope = DataScope::LegacyUnscoped;
            let mut sources = BTreeMap::new();
            let mut upper = 0;
            for (entity_id, row) in rows {
                match row {
                    Broken::Properties(properties) => {
                        put_source(&db, scope, kind, entity_id, &properties).await;
                        sources.insert(entity_id, properties);
                    }
                    Broken::Bytes(bytes) => {
                        // A row that no longer decodes keeps its membership.
                        crate::index_lifecycle::label_source::testing::put_raw_source_row(
                            &db, scope, kind, entity_id, "User", bytes,
                        )
                        .await;
                    }
                }
                upper = entity_id;
            }
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, upper).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            let pause =
                crate::index_lifecycle::outbox::step_pause::StepPause::arm(&db, |progress| {
                    matches!(
                        progress,
                        IndexOperationProgress::SecondaryBuild(
                            SecondaryBuildProgress::Constructing(SecondaryBuildStage::Scan(_))
                        )
                    )
                });
            // A writer epoch the later steps do not share.
            let held_epoch = WriterEpoch::from_bytes([0x5B; 16]).expect("writer epoch is non-nil");
            let OperationPointerObservation::Eligible(eligible) =
                observe_operation_pointer(&db, operation_id, held_epoch, NOW_MILLIS)
                    .await
                    .expect("operation pointer is readable")
            else {
                panic!("{case}: the queued scan is eligible");
            };
            let claimed = claim_operation(
                &db,
                &eligible,
                held_epoch,
                ClaimSequence::new(claim_sequence).expect("claim sequence is non-zero"),
                NOW_MILLIS,
                ClaimPermission::Normal,
            )
            .await
            .expect("scan claim succeeds")
            .expect("exact queued revision is claimable");
            claim_sequence += 1;
            let committed = {
                let step = execute_claimed_step(&db, &claimed, &driver, limits, NOW_MILLIS);
                tokio::pin!(step);
                tokio::select! {
                    () = pause.reached() => {}
                    outcome = &mut step => {
                        panic!("{case}: the scan committed before its pause: {outcome:?}")
                    }
                }
                let fixed = user_properties(&format!("repaired-{repaired}@example.com"));
                let key = source_key(scope, kind, repaired);
                db.put(&key, encode_properties(&fixed))
                    .await
                    .expect("the blocking row is repaired while the scan is held");
                sources.insert(repaired, fixed);
                pause.release();
                step.await
            };
            assert_eq!(
                committed.expect("a lost conflict releases the claim"),
                CommittedOperationStep::TransientFailure,
                "{case}: a repaired blocker must not commit"
            );
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed,
                "{case}: the retried scan converges"
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Returns the build stage a step result progressed to.
    fn progressed_stage(result: &IndexOperationStepResult) -> &SecondaryBuildStage {
        let IndexOperationStepResult::Progressed(IndexOperationProgress::SecondaryBuild(
            SecondaryBuildProgress::Constructing(stage),
        )) = result
        else {
            panic!("the step progressed a build: {result:?}");
        };
        stage
    }

    /// Returns one build stage's cumulative counters.
    fn stage_counters(stage: &SecondaryBuildStage) -> OperationCounters {
        match stage {
            SecondaryBuildStage::Scan(progress) => progress.counters,
            SecondaryBuildStage::CatchUp(progress) | SecondaryBuildStage::Validate(progress) => {
                progress.counters
            }
            SecondaryBuildStage::Activate(progress) => progress.counters,
        }
    }

    /// Runs one step outside the outbox, as a gated step's own transaction
    /// does after its gate, and returns its result. The step's physical
    /// writes commit only when `commit` is set; the checkpoint never does.
    async fn direct_step(
        db: &Db,
        driver: &SecondaryIndexDriver,
        operation_id: IndexOperationId,
        limits: SearchIndexBatchLimits,
        commit: bool,
    ) -> IndexOperationStepResult {
        let operation = read_operation(db, DataScope::LegacyUnscoped, operation_id)
            .await
            .expect("secondary operation is readable")
            .expect("secondary operation exists");
        let transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("direct step transaction begins");
        let execution = driver
            .step(
                db,
                &transaction,
                DataScope::LegacyUnscoped,
                &operation,
                DriverPreparation::Nothing,
                limits,
            )
            .await
            .expect("the direct step stages");
        if commit {
            transaction.commit().await.expect("the direct step commits");
        }
        execution.result().clone()
    }

    /// An activation drain that its transaction's budget stops keeps its
    /// stage, and the delta past the budget stays pending. Each budget is set
    /// to admit exactly the first of two pending reconciliations, measured by
    /// a step that rolls back. Validation drains no delta in its own
    /// transaction; it passes entities with pending deltas to the drains.
    #[tokio::test]
    async fn gated_drains_a_budget_stops_keep_their_stage() {
        {
            for budget in 0..4_usize {
                let db = test_db(&format!("secondary-drain-budget-{budget}")).await;
                let scope = DataScope::LegacyUnscoped;
                let definition = validated(
                    SecondaryIndexDefinition::node_equality("User", "email")
                        .expect("node equality definition"),
                );
                let mut sources = BTreeMap::new();
                for entity_id in 0..2 {
                    let properties = user_properties(&format!("seed-{entity_id}@example.com"));
                    put_source(&db, scope, IndexElementKind::Node, entity_id, &properties).await;
                    sources.insert(entity_id, properties);
                }
                let (operation_id, index_id, generation) =
                    create_build(&db, scope, &definition, 1).await;
                let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
                let mut claim_sequence = 1;
                drive_until_stage(&db, &driver, operation_id, &mut claim_sequence, |stage| {
                    matches!(stage, SecondaryBuildStage::Activate(_))
                })
                .await;
                for entity_id in 0..2 {
                    let after = user_properties(&format!("moved-{entity_id}@example.com"));
                    mutate_source(
                        &db,
                        &driver,
                        scope,
                        IndexElementKind::Node,
                        entity_id,
                        &sources[&entity_id],
                        &after,
                    )
                    .await
                    .expect("update records a build delta");
                    sources.insert(entity_id, after);
                }
                let start = build_stage(&db, operation_id).await;
                let before = stage_counters(&start);
                let generous = 8 * 1024 * 1024;
                let first = stage_counters(progressed_stage(
                    &direct_step(
                        &db,
                        &driver,
                        operation_id,
                        batch_limits(1, generous, 4096, generous),
                        false,
                    )
                    .await,
                ));
                let limits = match budget {
                    0 => batch_limits(1, generous, 4096, generous),
                    1 => batch_limits(1024, first.input_bytes - before.input_bytes, 4096, generous),
                    2 => batch_limits(
                        1024,
                        generous,
                        first.output_operations - before.output_operations,
                        generous,
                    ),
                    _ => batch_limits(
                        1024,
                        generous,
                        4096,
                        first.output_bytes - before.output_bytes,
                    ),
                };
                let result = direct_step(&db, &driver, operation_id, limits, true).await;
                let after = progressed_stage(&result);
                assert!(
                    matches!(start, SecondaryBuildStage::Activate(_)),
                    "the build was driven to activation"
                );
                assert!(
                    matches!(after, SecondaryBuildStage::Activate(_)),
                    "budget {budget} left activation: {after:?}"
                );
                assert_eq!(
                    generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation)
                        .await
                        .len(),
                    1,
                    "budget {budget}: the reconciliation past the budget stays pending"
                );
                assert_eq!(
                    drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                    CommittedOperationStep::Completed
                );
                assert_generation_equals_source(
                    &db,
                    scope,
                    &definition,
                    index_id,
                    generation,
                    &sources,
                )
                .await;
                db.close().await.expect("secondary test database closes");
            }
        }
    }

    /// Each write window brings more deltas than one transaction admits,
    /// whether the entity budget or an output budget is what stops it. The
    /// gated step holds the scope permit across bounded drains until the
    /// prefix is empty, so every step advances and the build activates within
    /// a fixed number of steps, for one build and for two builds sharing the
    /// scope.
    #[tokio::test]
    async fn gated_steps_converge_when_each_write_window_exceeds_a_batch() {
        // A fresh insert stages three writes, so four output operations admit
        // one per transaction while the entity budget would admit 1,024.
        let generous = 8 * 1024 * 1024;
        let output_bound = batch_limits(1024, generous, 4, generous);
        for (ordinal, (builds, limits)) in [1_usize, 2]
            .into_iter()
            .flat_map(|builds| [(builds, one_entity_limits()), (builds, output_bound)])
            .enumerate()
        {
            let db = test_db(&format!("secondary-window-above-batch-{ordinal}")).await;
            let scope = DataScope::LegacyUnscoped;
            let definitions = [
                SecondaryIndexDefinition::node_equality("User", "email"),
                SecondaryIndexDefinition::node_range("User", "email"),
            ]
            .into_iter()
            .take(builds)
            .map(|definition| validated(definition.expect("test definition is valid")))
            .collect::<Vec<_>>();
            let mut sources = BTreeMap::new();
            for entity_id in 0..2 {
                let properties = user_properties(&format!("seed-{entity_id}@example.com"));
                put_source(&db, scope, IndexElementKind::Node, entity_id, &properties).await;
                sources.insert(entity_id, properties);
            }
            let mut operations = Vec::new();
            for definition in &definitions {
                operations.push(create_build(&db, scope, definition, 1).await);
            }
            let gates = Arc::new(IndexScopeGates::default());
            let driver = SecondaryIndexDriver::new(Arc::clone(&gates));
            let mut claim_sequence = 1;
            for &(operation_id, _, _) in &operations {
                while !matches!(
                    build_stage(&db, operation_id).await,
                    SecondaryBuildStage::CatchUp(_)
                ) {
                    assert_eq!(
                        drive_one_with_limits(
                            &db,
                            &driver,
                            operation_id,
                            &mut claim_sequence,
                            limits
                        )
                        .await,
                        CommittedOperationStep::Progressed
                    );
                }
            }

            let mut running = operations.iter().map(|&(id, _, _)| id).collect::<Vec<_>>();
            for _ in 0..64 {
                let mut still_running = Vec::new();
                for operation_id in running {
                    // Three indexed inserts commit under the scope permit
                    // they hold. A step that fences waits for them; one
                    // whose backlog is beyond its gated reach first drains
                    // by exact keys without fencing, and validation fences
                    // only once it stalls, so those may finish first.
                    let in_flight = gates.mutation_permit(scope).await;
                    let pending = drive_one_with_limits(
                        &db,
                        &driver,
                        operation_id,
                        &mut claim_sequence,
                        limits,
                    );
                    tokio::pin!(pending);
                    let early = tokio::time::timeout(Duration::from_millis(50), &mut pending).await;
                    let first = sources.keys().next_back().map_or(0, |last| last + 1);
                    for entity_id in first..first + 3 {
                        let properties =
                            user_properties(&format!("window-{entity_id}@example.com"));
                        mutate_source(
                            &db,
                            &driver,
                            scope,
                            IndexElementKind::Node,
                            entity_id,
                            &[],
                            &properties,
                        )
                        .await
                        .expect("an in-flight write commits while the step waits");
                        sources.insert(entity_id, properties);
                    }
                    drop(in_flight);
                    // A fenced validation drains every pending delta, one
                    // transaction per entity under these limits.
                    let step = match early {
                        Ok(step) => step,
                        Err(_) => tokio::time::timeout(Duration::from_secs(60), pending)
                            .await
                            .expect("the step acquires the gate once the writes commit"),
                    };
                    match step {
                        CommittedOperationStep::Progressed => still_running.push(operation_id),
                        CommittedOperationStep::Completed => {}
                        step @ (CommittedOperationStep::TransientFailure
                        | CommittedOperationStep::Blocked) => {
                            panic!("a window above one batch must not stop the build: {step:?}")
                        }
                    }
                }
                running = still_running;
                if running.is_empty() {
                    break;
                }
            }
            assert!(
                running.is_empty(),
                "{builds} builds must activate while each window exceeds a batch"
            );
            for (definition, &(_, index_id, generation)) in definitions.iter().zip(&operations) {
                assert_generation_equals_source(
                    &db, scope, definition, index_id, generation, &sources,
                )
                .await;
            }
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A scan reads its source from a snapshot opened after the step's
    /// transaction. A write between the two that gives an earlier entity of
    /// the batch a later entity's unique value is a duplicate in the batch's
    /// view, not a stale claim: the step reports it instead of corruption,
    /// its commit conflicts with the write, and the retry blocks on the same
    /// duplicate durably.
    #[tokio::test]
    async fn a_unique_scan_reports_a_duplicate_written_after_its_transaction_began() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-scan-snapshot-skew", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let original = user_properties("original-0@example.com");
            let shared = user_properties("shared@example.com");
            put_source(&db, scope, kind, 0, &original).await;
            put_source(&db, scope, kind, 1, &shared).await;
            let (operation_id, _, _) = create_build(&db, scope, &definition, 1).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("secondary operation is readable")
                .expect("secondary operation exists");
            assert!(matches!(
                operation.progress(),
                IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(
                    SecondaryBuildStage::Scan(_)
                ))
            ));

            let transaction = db
                .begin(IsolationLevel::SerializableSnapshot)
                .expect("scan transaction begins");
            mutate_source(&db, &driver, scope, kind, 0, &original, &shared)
                .await
                .expect("a Building unique index admits the duplicate as a delta");
            let execution = driver
                .step(
                    &db,
                    &transaction,
                    scope,
                    &operation,
                    DriverPreparation::Nothing,
                    SearchIndexBackfillLimits::default().batch(),
                )
                .await
                .expect("the scan stages without reporting corruption");
            let is_duplicate = |blocker: &IndexOperationBlocker| {
                matches!(
                    blocker,
                    IndexOperationBlocker::UniquenessViolation {
                        first_entity_id,
                        second_entity_id,
                    } if first_entity_id.get() == 0 && second_entity_id.get() == 1
                )
            };
            assert!(
                matches!(execution.result(), IndexOperationStepResult::Blocked(blocker) if is_duplicate(blocker)),
                "{:?}",
                execution.result()
            );
            assert_eq!(
                transaction
                    .commit()
                    .await
                    .expect_err("the write after the transaction began conflicts")
                    .kind(),
                slatedb::ErrorKind::Transaction
            );

            let mut claim_sequence = 1;
            assert_eq!(
                drive_one(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Blocked
            );
            let blocked = read_operation(&db, scope, operation_id)
                .await
                .expect("blocked operation is readable")
                .expect("blocked operation exists");
            assert!(
                matches!(
                    blocked.execution_state(),
                    IndexOperationExecutionState::Blocked(blocker) if is_duplicate(blocker)
                ),
                "{:?}",
                blocked.execution_state()
            );
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A build blocked in catch-up drops its delta ledger, so writes while it
    /// waits for a retry grow nothing; the retried build starts again from
    /// one scan and converges to the source.
    #[tokio::test]
    async fn a_blocked_build_drops_its_ledger() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-ledger-blocked", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let mut sources = BTreeMap::new();
            for entity_id in 0..3 {
                let properties = user_properties(&format!("seed-{entity_id}@example.com"));
                put_source(&db, scope, kind, entity_id, &properties).await;
                sources.insert(entity_id, properties);
            }
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 3).await;
            let ledger = delta_ledger::DeltaGeneration {
                scope,
                index_id,
                generation,
            };
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
            // A writer that predates write-time uniqueness leaves a duplicate.
            let duplicate = sources[&2].clone();
            legacy_building_write(
                &db,
                &driver,
                scope,
                &definition,
                index_id,
                generation,
                1,
                &sources[&1],
                &duplicate,
            )
            .await;
            sources.insert(1, duplicate);
            // Catch-up observes the duplicate's delta through a new ledger and
            // its gated drain blocks on it.
            assert_eq!(
                drive_one(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Blocked
            );
            assert!(matches!(
                read_operation(&db, scope, operation_id)
                    .await
                    .expect("blocked operation is readable")
                    .expect("blocked operation exists")
                    .execution_state(),
                IndexOperationExecutionState::Blocked(
                    IndexOperationBlocker::UniquenessViolation { .. }
                )
            ));
            assert_eq!(driver.scope_gates.delta_ledgers().snapshot(ledger), None);

            let repaired = user_properties("repaired-1@example.com");
            mutate_source(&db, &driver, scope, kind, 1, &sources[&1], &repaired)
                .await
                .expect("the duplicate is repaired while the build is blocked");
            sources.insert(1, repaired);
            assert_eq!(
                driver.scope_gates.delta_ledgers().snapshot(ledger),
                None,
                "writes to a blocked build grow no ledger"
            );
            crate::index_lifecycle::outbox::retry_operation(&db, scope, operation_id)
                .await
                .expect("the blocked build retries at its checkpoint");
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A duplicate found by the activation drain blocks the build after the
    /// earlier entities' reconciliations commit; repairing the duplicate and
    /// retrying converges to the source.
    #[tokio::test]
    async fn a_blocked_validation_drain_commits_a_consistent_prefix() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-blocked-validation-drain", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let mut sources = BTreeMap::new();
            for entity_id in 0..3 {
                let properties = user_properties(&format!("seed-{entity_id}@example.com"));
                put_source(&db, scope, kind, entity_id, &properties).await;
                sources.insert(entity_id, properties);
            }
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 2).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            drive_until_stage(&db, &driver, operation_id, &mut claim_sequence, |stage| {
                matches!(stage, SecondaryBuildStage::Validate(_))
            })
            .await;
            // Writers now reject the duplicate; a build that began before they
            // claimed values during builds may still hold it as a delta.
            let moved = user_properties("moved-0@example.com");
            let duplicate = sources[&2].clone();
            for (entity_id, after) in [(0, moved), (1, duplicate)] {
                legacy_building_write(
                    &db,
                    &driver,
                    scope,
                    &definition,
                    index_id,
                    generation,
                    entity_id,
                    &sources[&entity_id],
                    &after,
                )
                .await;
                sources.insert(entity_id, after);
            }

            // Validation passes both entities, whose deltas are pending, to the
            // activation drain, which blocks on the duplicate.
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Blocked
            );
            let blocked = read_operation(&db, scope, operation_id)
                .await
                .expect("blocked operation is readable")
                .expect("blocked operation exists");
            assert!(matches!(
                blocked.execution_state(),
                IndexOperationExecutionState::Blocked(IndexOperationBlocker::UniquenessViolation {
                    first_entity_id,
                    second_entity_id,
                }) if first_entity_id.get() == 2 && second_entity_id.get() == 1
            ));
            let entity_key = |row: fn(IndexEntityStateKey) -> ScopedKey, entity_id: u64| {
                scoped_index_key(
                    scope,
                    row(IndexEntityStateKey {
                        index_id,
                        generation,
                        entity: IndexEntity {
                            kind,
                            id: IndexEntityId::new(entity_id),
                        },
                    }),
                )
            };
            for (key, present) in [
                (entity_key(ScopedKey::BuildDelta, 0), false),
                (entity_key(ScopedKey::AppliedState, 0), false),
                (entity_key(ScopedKey::BuildDelta, 1), true),
                (entity_key(ScopedKey::AppliedState, 1), true),
            ] {
                assert_eq!(
                    db.get(key)
                        .await
                        .expect("lifecycle row is readable")
                        .is_some(),
                    present
                );
            }

            let repaired = user_properties("repaired-1@example.com");
            mutate_source(&db, &driver, scope, kind, 1, &sources[&1], &repaired)
                .await
                .expect("the duplicate is repaired while the build is blocked");
            sources.insert(1, repaired);
            crate::index_lifecycle::outbox::retry_operation(&db, scope, operation_id)
                .await
                .expect("the blocked build retries at its checkpoint");
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// An entity that had its value when the build was created, lost it
    /// before the scan reached it, and regained it after keeps its entry in
    /// every lane. Its delta still names the original value, which the
    /// generation never held: without an applied row that value is only a
    /// candidate, so the drain writes the restored value although the delta
    /// calls it unchanged.
    #[tokio::test]
    async fn a_value_lost_before_the_scan_and_restored_after_keeps_its_entry() {
        let lanes = [
            (
                SecondaryIndexDefinition::node_equality("User", "email"),
                IndexElementKind::Node,
            ),
            (
                SecondaryIndexDefinition::node_unique_equality("User", "email"),
                IndexElementKind::Node,
            ),
            (
                SecondaryIndexDefinition::node_range("User", "email"),
                IndexElementKind::Node,
            ),
            (
                SecondaryIndexDefinition::edge_equality("User", "email"),
                IndexElementKind::Edge,
            ),
            (
                SecondaryIndexDefinition::edge_unique_equality("User", "email"),
                IndexElementKind::Edge,
            ),
            (
                SecondaryIndexDefinition::edge_range("User", "email"),
                IndexElementKind::Edge,
            ),
        ];
        let original = user_properties("original@example.com");
        let absences = [
            // The indexed property is removed.
            vec![Property::string("$label", "User")],
            // The entity moves to another label.
            vec![
                Property::string("$label", "Other"),
                Property::string("email", "original@example.com"),
            ],
        ];
        for (lane, (definition, kind)) in lanes.into_iter().enumerate() {
            let definition = validated(definition.expect("test definition is valid"));
            for (variant, absent) in absences.iter().enumerate() {
                let db = build_test_db(
                    &format!("secondary-restored-after-scan-{lane}-{variant}"),
                    &definition,
                )
                .await;
                let scope = DataScope::LegacyUnscoped;
                put_source(&db, scope, kind, 0, &original).await;
                let (operation_id, index_id, generation) =
                    create_build(&db, scope, &definition, 0).await;
                let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
                mutate_source(&db, &driver, scope, kind, 0, &original, absent)
                    .await
                    .expect("the value is lost before the scan");
                let mut claim_sequence = 1;
                drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
                mutate_source(&db, &driver, scope, kind, 0, absent, &original)
                    .await
                    .expect("the value is restored after the scan");
                assert_eq!(
                    drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                    CommittedOperationStep::Completed,
                    "lane {lane}, variant {variant}"
                );
                assert_generation_equals_source(
                    &db,
                    scope,
                    &definition,
                    index_id,
                    generation,
                    &BTreeMap::from([(0, original.clone())]),
                )
                .await;
                db.close().await.expect("secondary test database closes");
            }
        }
    }

    /// An entity deleted before the scan reached it leaves a delta naming the
    /// value it had when the build was created. Another entity takes that
    /// value before the scan, and the deleted entity never held it in the
    /// generation, so its drain leaves the new owner's entry alone instead
    /// of reporting a duplicate.
    #[tokio::test]
    async fn a_unique_value_freed_before_the_scan_does_not_block_its_new_owner() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-freed-before-scan", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let shared = user_properties("shared@example.com");
            let other = user_properties("other@example.com");
            put_source(&db, scope, kind, 0, &shared).await;
            put_source(&db, scope, kind, 1, &other).await;
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 1).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            mutate_source(&db, &driver, scope, kind, 0, &shared, &[])
                .await
                .expect("the first owner is deleted before the scan");
            mutate_source(&db, &driver, scope, kind, 1, &other, &shared)
                .await
                .expect("another entity takes the freed value before the scan");
            let mut claim_sequence = 1;
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &BTreeMap::from([(1, shared)]),
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A drain that releases a unique entity whose value it finds unchanged
    /// checks the entity's entry exactly as validation would have: a missing
    /// entry is corruption and another owner blocks the build, where the
    /// applied row used to be released unchecked. Each broken entry is
    /// injected directly.
    #[tokio::test]
    async fn a_release_drain_checks_an_unchanged_unique_entry() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            for (ordinal, foreign_owner) in [false, true].into_iter().enumerate() {
                let definition = unique_definition(kind);
                let db = build_test_db(
                    &format!("secondary-release-unchanged-unique-{ordinal}"),
                    &definition,
                )
                .await;
                let scope = DataScope::LegacyUnscoped;
                let kept = user_properties("kept@example.com");
                put_source(&db, scope, kind, 0, &kept).await;
                put_source(&db, scope, kind, 1, &user_properties("other@example.com")).await;
                let (operation_id, index_id, generation) =
                    create_build(&db, scope, &definition, 1).await;
                let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
                let mut claim_sequence = 1;
                drive_until_stage(&db, &driver, operation_id, &mut claim_sequence, |stage| {
                    matches!(stage, SecondaryBuildStage::Validate(_))
                })
                .await;
                let ValidatedDynamicIndexDefinition::Secondary(secondary) = &definition else {
                    unreachable!("secondary fixture is type-checked")
                };
                let entity = IndexEntityId::initial();
                let entry_key = secondary_entry_key(
                    scope,
                    index_id,
                    generation,
                    secondary,
                    canonical_value(secondary, &kept, entity)
                        .expect("fixture value is supported")
                        .expect("fixture value is indexed"),
                    entity,
                )
                .expect("fixture entry key validates");
                if foreign_owner {
                    db.put(
                        &entry_key,
                        encode_secondary_entry(&SecondaryEntryValue {
                            index_id,
                            generation,
                            lane: definition_lane(secondary),
                            entity_id: IndexEntityId::new(1),
                        }),
                    )
                    .await
                    .expect("the entry is pointed at another entity");
                } else {
                    db.delete(&entry_key).await.expect("the entry is removed");
                }
                // The entity leaves its value and returns inside the window,
                // through writes that, like those before writers claimed values
                // during builds, leave the broken entry in place.
                let away = user_properties("away@example.com");
                for (before, after) in [(&kept, &away), (&away, &kept)] {
                    legacy_building_write(
                        &db,
                        &driver,
                        scope,
                        &definition,
                        index_id,
                        generation,
                        0,
                        before,
                        after,
                    )
                    .await;
                }

                // Validation passes the entity, whose delta is pending, to the
                // activation drain.
                assert_eq!(
                    drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                    CommittedOperationStep::Blocked
                );
                let blocked = read_operation(&db, scope, operation_id)
                    .await
                    .expect("blocked operation is readable")
                    .expect("blocked operation exists");
                let expected = if foreign_owner {
                    IndexOperationBlocker::UniquenessViolation {
                        first_entity_id: IndexEntityId::new(1),
                        second_entity_id: entity,
                    }
                } else {
                    IndexOperationBlocker::InvariantViolation
                };
                assert_eq!(
                    blocked.execution_state(),
                    &IndexOperationExecutionState::Blocked(expected)
                );
                db.close().await.expect("secondary test database closes");
            }
        }
    }

    /// A unique entry the scan gave an earlier entity still names it after
    /// that entity moved off the value. A later entity that took the value
    /// before the scan reached it takes the stale claim over instead of
    /// blocking the build on a duplicate the source never held.
    #[tokio::test]
    async fn a_scan_takes_over_a_unique_claim_its_owner_moved_off() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-scan-stale-unique-owner", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let mut sources = BTreeMap::new();
            for (entity_id, email) in [(0, "taken@example.com"), (1, "spare@example.com")] {
                let properties = user_properties(email);
                put_source(&db, scope, kind, entity_id, &properties).await;
                sources.insert(entity_id, properties);
            }
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 1).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            // The first batch scans only entity 0, which claims its value.
            assert_eq!(
                drive_one_with_limits(
                    &db,
                    &driver,
                    operation_id,
                    &mut claim_sequence,
                    one_entity_limits()
                )
                .await,
                CommittedOperationStep::Progressed
            );
            assert!(matches!(
                build_stage(&db, operation_id).await,
                SecondaryBuildStage::Scan(_)
            ));
            for (entity_id, email) in [(0, "moved@example.com"), (1, "taken@example.com")] {
                let after = user_properties(email);
                mutate_source(
                    &db,
                    &driver,
                    scope,
                    kind,
                    entity_id,
                    &sources[&entity_id],
                    &after,
                )
                .await
                .expect("a building unique index records the move as a delta");
                sources.insert(entity_id, after);
            }
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Unique values that move between entities while the build records
    /// deltas leave entries naming entities that moved off them. A drain
    /// takes such a stale claim over instead of blocking on it, whichever
    /// entity it reconciles first: for a value moved to an entity that sorts
    /// first, and for two entities swapping values, in catch-up and inside a
    /// validation window.
    #[tokio::test]
    async fn unique_drains_take_over_claims_their_owners_moved_off() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            for (ordinal, validate) in [false, true].into_iter().enumerate() {
                for swap in [false, true] {
                    let definition = unique_definition(kind);
                    let db = build_test_db(
                        &format!("secondary-unique-stale-owner-{ordinal}-{swap}"),
                        &definition,
                    )
                    .await;
                    let scope = DataScope::LegacyUnscoped;
                    let mut sources = BTreeMap::new();
                    for (entity_id, email) in [(0, "low@example.com"), (1, "high@example.com")] {
                        let properties = user_properties(email);
                        put_source(&db, scope, kind, entity_id, &properties).await;
                        sources.insert(entity_id, properties);
                    }
                    let (operation_id, index_id, generation) =
                        create_build(&db, scope, &definition, 1).await;
                    let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
                    let mut claim_sequence = 1;
                    let reached: fn(&SecondaryBuildStage) -> bool = if validate {
                        |stage| matches!(stage, SecondaryBuildStage::Validate(_))
                    } else {
                        |stage| matches!(stage, SecondaryBuildStage::CatchUp(_))
                    };
                    drive_until_stage(&db, &driver, operation_id, &mut claim_sequence, reached)
                        .await;
                    // Entity 0 sorts first and takes entity 1's value; entity 1
                    // takes entity 0's value or moves away.
                    let moves = if swap {
                        [(0, "high@example.com"), (1, "low@example.com")]
                    } else {
                        [(1, "away@example.com"), (0, "high@example.com")]
                    };
                    // Writes before writers claimed values during builds left
                    // these moves as deltas only, so the entries go stale.
                    for (entity_id, email) in moves {
                        let after = user_properties(email);
                        legacy_building_write(
                            &db,
                            &driver,
                            scope,
                            &definition,
                            index_id,
                            generation,
                            entity_id,
                            &sources[&entity_id],
                            &after,
                        )
                        .await;
                        sources.insert(entity_id, after);
                    }
                    assert_eq!(
                        drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                        CommittedOperationStep::Completed,
                        "validate {validate}, swap {swap}"
                    );
                    assert_generation_equals_source(
                        &db,
                        scope,
                        &definition,
                        index_id,
                        generation,
                        &sources,
                    )
                    .await;
                    db.close().await.expect("secondary test database closes");
                }
            }
        }
    }

    /// An exact catch-up batch that takes a stale claim over from an entity
    /// later in the same batch reconciles that entity from its delta, since
    /// the applied row the batch read for it is gone.
    #[tokio::test]
    async fn exact_catch_up_takes_over_a_claim_from_an_entity_later_in_its_batch() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-exact-stale-unique-owner", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let mut sources = BTreeMap::new();
            for (entity_id, email) in [(0, "low@example.com"), (1, "high@example.com")] {
                let properties = user_properties(email);
                put_source(&db, scope, kind, entity_id, &properties).await;
                sources.insert(entity_id, properties);
            }
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 1).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            let operation =
                drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
            for (entity_id, email) in [(1, "away@example.com"), (0, "high@example.com")] {
                let after = user_properties(email);
                mutate_source(
                    &db,
                    &driver,
                    scope,
                    kind,
                    entity_id,
                    &sources[&entity_id],
                    &after,
                )
                .await
                .expect("a building unique index records the move as a delta");
                sources.insert(entity_id, after);
            }
            let prepared = PreparedSecondaryOperationStep {
                step: PreparedSecondaryStep::Exact {
                    keys: (0..2)
                        .map(|entity_id| IndexEntityStateKey {
                            index_id,
                            generation,
                            entity: IndexEntity {
                                kind,
                                id: IndexEntityId::new(entity_id),
                            },
                        })
                        .collect(),
                },
            };
            let transaction = db
                .begin(IsolationLevel::SerializableSnapshot)
                .expect("exact catch-up transaction begins");
            let execution = prepared
                .stage(
                    &transaction,
                    scope,
                    &operation,
                    SearchIndexBackfillLimits::default().batch(),
                )
                .await
                .expect("exact catch-up stages");
            assert!(
                matches!(
                    execution.result(),
                    IndexOperationStepResult::Progressed(IndexOperationProgress::SecondaryBuild(
                        SecondaryBuildProgress::Constructing(SecondaryBuildStage::CatchUp(_))
                    ))
                ),
                "the stale claim does not block the batch"
            );
            transaction.commit().await.expect("exact catch-up commits");
            assert!(
                generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation)
                    .await
                    .is_empty()
            );
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Only a catch-up backlog within [`GATED_BACKLOG_BATCHES`] takes the
    /// exclusive gate; a larger one is reconciled by exact keys while writes
    /// continue, without waiting for the scope's in-flight writes.
    #[tokio::test]
    async fn only_a_catch_up_backlog_within_its_gated_reach_waits_for_scope_mutations() {
        let db = test_db("secondary-catch-up-final-barrier").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let entities = 10_u64;
        for entity_id in 0..entities {
            let properties = user_properties(&format!("seed-{entity_id}@example.com"));
            put_source(&db, scope, IndexElementKind::Node, entity_id, &properties).await;
        }
        let (operation_id, index_id, generation) =
            create_build(&db, scope, &definition, entities - 1).await;
        let gates = Arc::new(IndexScopeGates::default());
        let driver = SecondaryIndexDriver::new(Arc::clone(&gates));
        let mut claim_sequence = 1;
        let operation = drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
        for entity_id in 0..entities {
            mutate_source(
                &db,
                &driver,
                scope,
                IndexElementKind::Node,
                entity_id,
                &user_properties(&format!("seed-{entity_id}@example.com")),
                &user_properties(&format!("updated-{entity_id}@example.com")),
            )
            .await
            .expect("update records one build delta");
        }

        // The ten deltas are equally sized. An input budget whose reach
        // covers their bytes admits them; one whose reach falls a byte short
        // does not, and its first batch then holds one delta. A budget
        // smaller than any delta still names the first one, for exact
        // catch-up to report oversized.
        let delta_bytes = generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation)
            .await
            .iter()
            .map(|(key, value)| u64::try_from(key.len() + value.len()).expect("row fits u64"))
            .sum::<u64>();
        let reach = u64::try_from(GATED_BACKLOG_BATCHES).expect("reach fits u64");
        let generous = 8 * 1024 * 1024;
        for (limits, gated) in [
            (SearchIndexBackfillLimits::default().batch(), true),
            (one_entity_limits(), false),
            (batch_limits(2, generous, 4096, generous), true),
            (
                batch_limits(1024, delta_bytes.div_ceil(reach), 4096, generous),
                true,
            ),
            (
                batch_limits(1024, (delta_bytes - 1) / reach, 4096, generous),
                false,
            ),
            (batch_limits(1024, 1, 4096, generous), false),
        ] {
            let observed = gates
                .delta_ledgers()
                .observe(
                    &db,
                    delta_ledger::DeltaGeneration {
                        scope,
                        index_id,
                        generation,
                    },
                    limits,
                    delta_ledger::Reach::Batches(GATED_BACKLOG_BATCHES),
                )
                .await
                .expect("catch-up selection is observed");
            assert_eq!(
                !observed.exceeds(limits, GATED_BACKLOG_BATCHES),
                gated,
                "{limits:?}"
            );
            assert!(
                gated
                    || first_batch(&observed, scope, &operation, limits)
                        .expect("first batch decodes")
                        .len()
                        == 1,
                "{limits:?}: the first batch holds one delta"
            );
        }
        // Exact-key preparation commits nothing, so the gated case runs last:
        // its drain empties the prefix.
        for (limits, waits) in [
            (one_entity_limits(), false),
            (SearchIndexBackfillLimits::default().batch(), true),
        ] {
            let mutation = gates.mutation_permit(scope).await;
            let prepared = driver.prepare_step(&db, scope, &operation, limits);
            tokio::pin!(prepared);
            if waits {
                assert!(
                    tokio::time::timeout(Duration::from_millis(50), &mut prepared)
                        .await
                        .is_err(),
                    "a backlog within the gated reach must wait for exclusive scope authority"
                );
                drop(mutation);
                let prepared = tokio::time::timeout(Duration::from_secs(2), prepared)
                    .await
                    .expect("the barrier acquires after the mutation finishes")
                    .expect("the barrier prepares");
                assert_eq!(prepared.family(), IndexOperationFamily::Secondary);
            } else {
                let prepared = tokio::time::timeout(Duration::from_secs(2), prepared)
                    .await
                    .expect("exact-key preparation does not wait for the shared scope permit")
                    .expect("exact-key catch-up prepares");
                assert_eq!(prepared.family(), IndexOperationFamily::Secondary);
                drop(prepared);
                drop(mutation);
            }
        }
        assert!(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation)
                .await
                .is_empty(),
            "the gated step drains the prefix before its own transaction opens"
        );
        db.close().await.expect("secondary test database closes");
    }

    /// Catch-up fences the scope's writers but leaves planning alone: the
    /// write fence neither excludes shared catalog permits nor advances the
    /// catalog version. Validation fences neither. Only activation, which
    /// changes the Active index set, takes the lifecycle permit, excluding
    /// planning and advancing the version as it is released.
    #[tokio::test]
    async fn only_activation_gates_planning_and_advances_the_catalog_version() {
        let db = test_db("secondary-step-gates").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let entities = 4_u64;
        for entity_id in 0..entities {
            let properties = user_properties(&format!("seed-{entity_id}@example.com"));
            put_source(&db, scope, IndexElementKind::Node, entity_id, &properties).await;
        }
        let (operation_id, _, _) = create_build(&db, scope, &definition, entities - 1).await;
        let gates = Arc::new(IndexScopeGates::default());
        let driver = SecondaryIndexDriver::new(Arc::clone(&gates));
        let mut claim_sequence = 1;
        let limits = SearchIndexBackfillLimits::default().batch();
        type StageCase = (&'static str, bool, bool, fn(&SecondaryBuildStage) -> bool);
        let stages: [StageCase; 3] = [
            ("catch-up", true, true, |stage| {
                matches!(stage, SecondaryBuildStage::CatchUp(_))
            }),
            ("validation", false, true, |stage| {
                matches!(stage, SecondaryBuildStage::Validate(_))
            }),
            ("activation", true, false, |stage| {
                matches!(stage, SecondaryBuildStage::Activate(_))
            }),
        ];
        for (stage, fences_writers, planning_continues, reached) in stages {
            drive_until_stage(&db, &driver, operation_id, &mut claim_sequence, reached).await;
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("secondary operation is readable")
                .expect("secondary operation exists");
            let before = gates.catalog_permit(scope).await.version();
            let prepared = driver
                .prepare_step(&db, scope, &operation, limits)
                .await
                .expect("the gated step prepares");
            let writer =
                tokio::time::timeout(Duration::from_millis(50), gates.mutation_permit(scope)).await;
            assert_eq!(
                writer.is_err(),
                fences_writers,
                "{stage}: only catch-up and activation fence writers"
            );
            drop(writer);
            let planning =
                tokio::time::timeout(Duration::from_millis(50), gates.catalog_permit(scope)).await;
            assert_eq!(
                planning.is_ok(),
                planning_continues,
                "{stage}: only activation excludes planning"
            );
            drop(planning);
            drop(prepared);
            assert_eq!(
                gates.catalog_permit(scope).await.version() == before,
                planning_continues,
                "{stage}: only activation advances the catalog version"
            );
        }
        db.close().await.expect("secondary test database closes");
    }

    /// Seeds `entities` users of `definition`'s element kind, starts a build
    /// over them, and drives it to the first stage `reached` accepts.
    async fn build_at_stage(
        name: &str,
        definition: &ValidatedDynamicIndexDefinition,
        entities: u64,
        reached: fn(&SecondaryBuildStage) -> bool,
    ) -> (
        Db,
        Arc<IndexScopeGates>,
        SecondaryIndexDriver,
        IndexOperationId,
        IndexId,
        IndexGenerationId,
        u64,
        BTreeMap<u64, Vec<Property>>,
    ) {
        let db = build_test_db(name, definition).await;
        let scope = DataScope::LegacyUnscoped;
        let mut sources = BTreeMap::new();
        for entity_id in 0..entities {
            let properties = user_properties(&format!("seed-{entity_id}@example.com"));
            put_source(
                &db,
                scope,
                definition.identity().element_kind(),
                entity_id,
                &properties,
            )
            .await;
            sources.insert(entity_id, properties);
        }
        let (operation_id, index_id, generation) =
            create_build(&db, scope, definition, entities - 1).await;
        let gates = Arc::new(IndexScopeGates::default());
        let driver = SecondaryIndexDriver::new(Arc::clone(&gates));
        let mut claim_sequence = 1;
        drive_until_stage(&db, &driver, operation_id, &mut claim_sequence, reached).await;
        (
            db,
            gates,
            driver,
            operation_id,
            index_id,
            generation,
            claim_sequence,
            sources,
        )
    }

    fn is_validation(stage: &SecondaryBuildStage) -> bool {
        matches!(stage, SecondaryBuildStage::Validate(_))
    }

    fn is_activation(stage: &SecondaryBuildStage) -> bool {
        matches!(stage, SecondaryBuildStage::Activate(_))
    }

    /// The public `entities` progress counts each source entity once for
    /// equality, unique, and range builds: validation revisits every applied
    /// row, which shows as bytes and operations, never as entities. The
    /// label's rows lie between rows of another label, which its scanning
    /// steps read and never count.
    #[tokio::test]
    async fn progress_counts_each_source_entity_once() {
        const ENTITIES: u64 = 10;
        let limits = SearchIndexBatchLimits::try_new(
            std::num::NonZeroUsize::new(3).expect("three is positive"),
            std::num::NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
            std::num::NonZeroU64::new(4096).expect("operation limit is positive"),
            std::num::NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
            std::num::NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
        )
        .expect("three-entity test limits are internally consistent");
        for definition in [
            SecondaryIndexDefinition::node_equality("User", "email"),
            SecondaryIndexDefinition::node_unique_equality("User", "email"),
            SecondaryIndexDefinition::edge_unique_equality("User", "email"),
            SecondaryIndexDefinition::node_range("User", "rank"),
        ] {
            let definition = validated(definition.expect("test definition is valid"));
            let kind = definition.identity().element_kind();
            let db = build_test_db("secondary-progress-entities", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            for entity_id in 0..2 * ENTITIES {
                let mut properties = user_properties(&format!("seed-{entity_id}@example.com"));
                if entity_id % 2 == 1 {
                    properties[0] = Property::string("$label", "Other");
                }
                properties.push(Property::i64(
                    "rank",
                    i64::try_from(entity_id).expect("rank fits"),
                ));
                put_source(&db, scope, kind, entity_id, &properties).await;
            }
            let (operation_id, _, _) =
                create_build(&db, scope, &definition, 2 * ENTITIES - 1).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let status = |record: IndexOperationRecord| {
                let status = crate::index_lifecycle::IndexOperationStatus::from_record(&record);
                (status.common().stage, status.common().progress)
            };
            let mut claim_sequence = 1;
            let mut validation_steps = 0;
            let (mut stage, mut progress) = status(
                read_operation(&db, scope, operation_id)
                    .await
                    .unwrap()
                    .unwrap(),
            );
            loop {
                let step =
                    drive_one_with_limits(&db, &driver, operation_id, &mut claim_sequence, limits)
                        .await;
                let (next_stage, next_progress) = status(
                    read_operation(&db, scope, operation_id)
                        .await
                        .unwrap()
                        .unwrap(),
                );
                assert!(
                    next_progress.entities <= ENTITIES,
                    "{stage:?} counted an entity twice: {next_progress:?}"
                );
                if stage == crate::index_lifecycle::IndexOperationStage::Validate {
                    assert_eq!(next_progress.entities, ENTITIES);
                    // Validation reports its reads as bytes.
                    if next_progress.input_bytes > progress.input_bytes {
                        validation_steps += 1;
                    }
                }
                (stage, progress) = (next_stage, next_progress);
                if step != CommittedOperationStep::Progressed {
                    assert_eq!(step, CommittedOperationStep::Completed);
                    break;
                }
            }
            assert!(
                validation_steps > 1,
                "validation read rows in several batches"
            );
            assert_eq!(progress.entities, ENTITIES);
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A validation step neither waits for in-flight writes nor blocks new
    /// ones: it commits while a graph transaction holds the scope's shared
    /// mutation permit.
    #[tokio::test]
    async fn validation_releases_rows_while_writes_continue() {
        for definition in [
            SecondaryIndexDefinition::node_equality("User", "email"),
            SecondaryIndexDefinition::node_unique_equality("User", "email"),
            SecondaryIndexDefinition::edge_unique_equality("User", "email"),
        ] {
            let definition = validated(definition.expect("test definition is valid"));
            let (db, gates, driver, operation_id, index_id, generation, mut claim_sequence, _) =
                build_at_stage(
                    "secondary-validation-ungated",
                    &definition,
                    4,
                    is_validation,
                )
                .await;
            let scope = DataScope::LegacyUnscoped;
            let in_flight = gates.mutation_permit(scope).await;
            let step = tokio::time::timeout(
                Duration::from_secs(5),
                drive_one(&db, &driver, operation_id, &mut claim_sequence),
            )
            .await
            .expect("validation does not wait for in-flight writes");
            assert_eq!(step, CommittedOperationStep::Progressed);
            assert!(
                generation_rows(&db, scope, RecordKind::AppliedState, index_id, generation)
                    .await
                    .is_empty(),
                "validation released every row while the write was in flight"
            );
            assert!(is_activation(&build_stage(&db, operation_id).await));
            drop(in_flight);
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A write that records a delta for an entity after a validation batch's
    /// snapshot conflicts with the batch's point read of that delta, so the
    /// batch cannot release a row the new delta depends on.
    #[tokio::test]
    async fn a_write_racing_a_validation_batch_makes_it_retry() {
        for definition in [
            SecondaryIndexDefinition::node_equality("User", "email"),
            SecondaryIndexDefinition::node_unique_equality("User", "email"),
            SecondaryIndexDefinition::edge_unique_equality("User", "email"),
        ] {
            let definition = validated(definition.expect("test definition is valid"));
            let kind = definition.identity().element_kind();
            let (
                db,
                _,
                driver,
                operation_id,
                index_id,
                generation,
                mut claim_sequence,
                mut sources,
            ) = build_at_stage("secondary-validation-race", &definition, 3, is_validation).await;
            let scope = DataScope::LegacyUnscoped;
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("operation reads")
                .expect("operation exists");
            let transaction = db
                .begin(IsolationLevel::SerializableSnapshot)
                .expect("validation transaction begins");
            let after = user_properties("raced@example.com");
            mutate_source(&db, &driver, scope, kind, 1, &sources[&1], &after)
                .await
                .expect("the racing write commits");
            sources.insert(1, after);
            driver
                .step(
                    &db,
                    &transaction,
                    scope,
                    &operation,
                    DriverPreparation::Nothing,
                    SearchIndexBackfillLimits::default().batch(),
                )
                .await
                .expect("the batch stages from its snapshot");
            assert!(
                transaction.commit().await.is_err(),
                "the batch conflicts with the write on the entity it released"
            );
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A unique validation batch counts each entity's source row against its
    /// input budget, as the scan did, reading source rows a group at a time,
    /// so large properties cannot make one batch read past the budget.
    #[tokio::test]
    async fn a_unique_validation_batch_counts_source_rows_against_its_input_budget() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let entities = 6_u64;
            let (db, _, driver, operation_id, index_id, generation, mut claim_sequence, _) =
                build_at_stage(
                    "secondary-validation-budget",
                    &definition,
                    entities,
                    is_validation,
                )
                .await;
            let scope = DataScope::LegacyUnscoped;
            let applied =
                generation_rows(&db, scope, RecordKind::AppliedState, index_id, generation).await;
            assert_eq!(applied.len(), 6);
            let source = db
                .get(source_key(scope, kind, 0))
                .await
                .expect("source reads")
                .expect("source exists");
            let (key, value) = &applied[0];
            let per_row = u64::try_from(key.len() + value.len() + source.len()).expect("fits");
            let generous = 8 * 1024 * 1024;
            let limits = batch_limits(1024, per_row * 2 + per_row / 2, 4096, generous);
            assert_eq!(
                drive_one_with_limits(&db, &driver, operation_id, &mut claim_sequence, limits)
                    .await,
                CommittedOperationStep::Progressed
            );
            assert!(is_validation(&build_stage(&db, operation_id).await));
            assert_eq!(
                generation_rows(&db, scope, RecordKind::AppliedState, index_id, generation)
                    .await
                    .len(),
                4,
                "the budget admits two rows with their source rows"
            );
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A prepared validation batch observed its keys before its transaction
    /// opened and reads its rows by key, so a write to an entity beyond the
    /// batch commits without making the batch retry.
    #[tokio::test]
    async fn a_validation_batch_commits_through_writes_beyond_it() {
        for definition in [
            SecondaryIndexDefinition::node_equality("User", "email"),
            SecondaryIndexDefinition::node_unique_equality("User", "email"),
            SecondaryIndexDefinition::edge_unique_equality("User", "email"),
        ] {
            let definition = validated(definition.expect("test definition is valid"));
            let kind = definition.identity().element_kind();
            let (db, _, driver, operation_id, _, _, mut claim_sequence, sources) = build_at_stage(
                "secondary-validation-point-reads",
                &definition,
                3,
                is_validation,
            )
            .await;
            let scope = DataScope::LegacyUnscoped;
            let limits = one_entity_limits();
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("operation reads")
                .expect("operation exists");
            let prepared = driver
                .prepare_step(&db, scope, &operation, limits)
                .await
                .expect("validation prepares");
            let PreparedIndexOperationStep::Secondary { prepared, .. } = &prepared else {
                panic!("validation prepares an observed batch");
            };
            let transaction = db
                .begin(IsolationLevel::SerializableSnapshot)
                .expect("validation transaction begins");
            mutate_source(
                &db,
                &driver,
                scope,
                kind,
                2,
                &sources[&2],
                &user_properties("beyond@example.com"),
            )
            .await
            .expect("a write beyond the batch commits");
            prepared
                .stage(&transaction, scope, &operation, limits)
                .await
                .expect("the batch stages");
            transaction
                .commit()
                .await
                .expect("the batch commits through the write beyond it");
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Validation keeps the row of an entity with a pending delta and moves
    /// on; activation reconciles the delta and releases the row with it. (A
    /// write to a unique generation deletes the row itself, so this uses a
    /// non-unique index.)
    #[tokio::test]
    async fn validation_passes_an_entity_with_a_pending_delta_to_activation() {
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let (db, _, driver, operation_id, index_id, generation, mut claim_sequence, mut sources) =
            build_at_stage(
                "secondary-validation-pending",
                &definition,
                3,
                is_validation,
            )
            .await;
        let scope = DataScope::LegacyUnscoped;
        let after = user_properties("pending@example.com");
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            1,
            &sources[&1],
            &after,
        )
        .await
        .expect("the write records a delta");
        sources.insert(1, after);
        assert_eq!(
            drive_one(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Progressed
        );
        assert!(is_activation(&build_stage(&db, operation_id).await));
        let applied =
            generation_rows(&db, scope, RecordKind::AppliedState, index_id, generation).await;
        assert_eq!(
            applied.len(),
            1,
            "only the entity with a pending delta keeps its row"
        );
        assert_eq!(
            drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        assert!(
            generation_rows(&db, scope, RecordKind::AppliedState, index_id, generation)
                .await
                .is_empty()
        );
        assert_generation_equals_source(&db, scope, &definition, index_id, generation, &sources)
            .await;
        db.close().await.expect("secondary test database closes");
    }

    /// A validation preparation that finds the cursor where the previous one
    /// left it made no progress, as when its batch lost its commit. After
    /// [`PREPARATIONS_BEFORE_FENCE`] such preparations the next one
    /// fences writers, and a batch that moves the cursor resets the count.
    #[tokio::test]
    async fn a_validation_batch_that_keeps_losing_conflicts_fences_writers() {
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let (db, gates, driver, operation_id, _, _, mut claim_sequence, _) = build_at_stage(
            "secondary-validation-fallback",
            &definition,
            4,
            is_validation,
        )
        .await;
        let scope = DataScope::LegacyUnscoped;
        let limits = one_entity_limits();
        let operation = read_operation(&db, scope, operation_id)
            .await
            .expect("operation reads")
            .expect("operation exists");
        let writer_waits = || async {
            tokio::time::timeout(Duration::from_millis(50), gates.mutation_permit(scope))
                .await
                .is_err()
        };
        for attempt in 1..=PREPARATIONS_BEFORE_FENCE + 1 {
            let prepared = driver
                .prepare_step(&db, scope, &operation, limits)
                .await
                .expect("validation prepares");
            assert_eq!(
                writer_waits().await,
                attempt > PREPARATIONS_BEFORE_FENCE,
                "attempt {attempt}"
            );
            drop(prepared);
        }
        assert_eq!(
            drive_one_with_limits(&db, &driver, operation_id, &mut claim_sequence, limits).await,
            CommittedOperationStep::Progressed
        );
        let operation = read_operation(&db, scope, operation_id)
            .await
            .expect("operation reads")
            .expect("operation exists");
        assert!(is_validation(&build_stage(&db, operation_id).await));
        let prepared = driver
            .prepare_step(&db, scope, &operation, limits)
            .await
            .expect("validation prepares");
        assert!(
            !writer_waits().await,
            "a batch that moved the cursor resets the count"
        );
        drop(prepared);
        db.close().await.expect("secondary test database closes");
    }

    /// A validation backlog beyond the gated reach is reconciled by exact keys
    /// while writes continue, keeping validation's cursor; once it fits,
    /// validation releases rows again, and activation drains only the rest.
    #[tokio::test]
    async fn validation_drains_a_backlog_beyond_its_reach_without_fencing() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let entities = 12_u64;
            let (
                db,
                gates,
                driver,
                operation_id,
                index_id,
                generation,
                mut claim_sequence,
                mut sources,
            ) = build_at_stage(
                "secondary-validation-exact",
                &definition,
                entities,
                is_validation,
            )
            .await;
            let scope = DataScope::LegacyUnscoped;
            for entity_id in 0..entities {
                let after = user_properties(&format!("moved-{entity_id}@example.com"));
                mutate_source(
                    &db,
                    &driver,
                    scope,
                    kind,
                    entity_id,
                    &sources[&entity_id],
                    &after,
                )
                .await
                .expect("the write records a delta");
                sources.insert(entity_id, after);
            }
            let limits = one_entity_limits();
            let reach = u64::try_from(GATED_BACKLOG_BATCHES).expect("reach fits u64");
            let SecondaryBuildStage::Validate(start) = build_stage(&db, operation_id).await else {
                panic!("the build waits in validation");
            };
            for remaining in (reach + 1..=entities).rev() {
                let in_flight = gates.mutation_permit(scope).await;
                let step = tokio::time::timeout(
                    Duration::from_secs(5),
                    drive_one_with_limits(&db, &driver, operation_id, &mut claim_sequence, limits),
                )
                .await
                .unwrap_or_else(|_| panic!("{remaining} deltas: an exact drain does not wait"));
                assert_eq!(step, CommittedOperationStep::Progressed);
                let SecondaryBuildStage::Validate(after) = build_stage(&db, operation_id).await
                else {
                    panic!("{remaining} deltas: an exact drain stays in validation");
                };
                assert_eq!(after.cursor, start.cursor, "{remaining} deltas");
                assert_eq!(
                    generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation)
                        .await
                        .len(),
                    usize::try_from(remaining - 1).expect("small count"),
                );
                drop(in_flight);
            }
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Activation's permit stops planning and every writer, so it reconciles
    /// all but [`ACTIVATION_BACKLOG_BATCHES`] of what validation left by exact
    /// keys while writes continue, staying in activation, and takes the
    /// permit only for the rest.
    #[tokio::test]
    async fn activation_reconciles_all_but_one_batch_without_its_permit() {
        for (ordinal, definition) in [
            SecondaryIndexDefinition::node_equality("User", "email"),
            SecondaryIndexDefinition::node_unique_equality("User", "email"),
            SecondaryIndexDefinition::edge_unique_equality("User", "email"),
        ]
        .into_iter()
        .enumerate()
        {
            let definition = validated(definition.expect("test definition is valid"));
            let kind = definition.identity().element_kind();
            let entities = 6_u64;
            let (
                db,
                gates,
                driver,
                operation_id,
                index_id,
                generation,
                mut claim_sequence,
                mut sources,
            ) = build_at_stage(
                &format!("secondary-activation-exact-{ordinal}"),
                &definition,
                entities,
                is_activation,
            )
            .await;
            let scope = DataScope::LegacyUnscoped;
            for entity_id in 0..entities {
                let after = user_properties(&format!("moved-{entity_id}@example.com"));
                mutate_source(
                    &db,
                    &driver,
                    scope,
                    kind,
                    entity_id,
                    &sources[&entity_id],
                    &after,
                )
                .await
                .expect("the write records a delta");
                sources.insert(entity_id, after);
            }
            let limits = one_entity_limits();
            let reach = u64::try_from(ACTIVATION_BACKLOG_BATCHES).expect("reach fits u64");
            for remaining in (reach + 1..=entities).rev() {
                let in_flight = gates.mutation_permit(scope).await;
                let step = tokio::time::timeout(
                    Duration::from_secs(5),
                    drive_one_with_limits(&db, &driver, operation_id, &mut claim_sequence, limits),
                )
                .await
                .unwrap_or_else(|_| panic!("{remaining} deltas: an exact drain takes no permit"));
                assert_eq!(step, CommittedOperationStep::Progressed);
                assert!(
                    is_activation(&build_stage(&db, operation_id).await),
                    "{remaining} deltas: an exact drain stays in activation"
                );
                assert_eq!(
                    generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation)
                        .await
                        .len(),
                    usize::try_from(remaining - 1).expect("small count"),
                );
                drop(in_flight);
            }
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("operation reads")
                .expect("operation exists");
            let in_flight = gates.mutation_permit(scope).await;
            let prepared = driver.prepare_step(&db, scope, &operation, limits);
            tokio::pin!(prepared);
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut prepared)
                    .await
                    .is_err(),
                "a backlog within one batch waits for the permit"
            );
            drop(in_flight);
            drop(
                tokio::time::timeout(Duration::from_secs(2), prepared)
                    .await
                    .expect("activation takes the permit once the write commits")
                    .expect("activation prepares"),
            );
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Writes faster than activation's exact drains cannot keep it from
    /// finishing: after [`PREPARATIONS_BEFORE_FENCE`] exact preparations it
    /// takes the permit and drains whatever is left beneath it.
    #[tokio::test]
    async fn activation_takes_its_permit_once_its_exact_preparations_run_out() {
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let fenced = 4_u64;
        let entities = u64::from(PREPARATIONS_BEFORE_FENCE) + fenced;
        let (
            db,
            gates,
            driver,
            operation_id,
            index_id,
            generation,
            mut claim_sequence,
            mut sources,
        ) = build_at_stage(
            "secondary-activation-exact-bound",
            &definition,
            entities,
            is_activation,
        )
        .await;
        let scope = DataScope::LegacyUnscoped;
        for entity_id in 0..entities {
            let after = user_properties(&format!("moved-{entity_id}@example.com"));
            mutate_source(
                &db,
                &driver,
                scope,
                IndexElementKind::Node,
                entity_id,
                &sources[&entity_id],
                &after,
            )
            .await
            .expect("the write records a delta");
            sources.insert(entity_id, after);
        }
        let limits = one_entity_limits();
        for attempt in 1..=PREPARATIONS_BEFORE_FENCE {
            let in_flight = gates.mutation_permit(scope).await;
            let step = tokio::time::timeout(
                Duration::from_secs(5),
                drive_one_with_limits(&db, &driver, operation_id, &mut claim_sequence, limits),
            )
            .await
            .unwrap_or_else(|_| panic!("attempt {attempt}: an exact drain takes no permit"));
            assert_eq!(
                step,
                CommittedOperationStep::Progressed,
                "attempt {attempt}"
            );
            drop(in_flight);
        }
        let deltas = || generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation);
        assert_eq!(
            deltas().await.len(),
            usize::try_from(fenced).expect("small count")
        );
        let operation = read_operation(&db, scope, operation_id)
            .await
            .expect("operation reads")
            .expect("operation exists");
        let in_flight = gates.mutation_permit(scope).await;
        let prepared = driver.prepare_step(&db, scope, &operation, limits);
        tokio::pin!(prepared);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut prepared)
                .await
                .is_err(),
            "a backlog beyond one batch takes the permit once exact preparations run out"
        );
        drop(in_flight);
        let prepared = tokio::time::timeout(Duration::from_secs(2), prepared)
            .await
            .expect("activation takes the permit once the write commits")
            .expect("activation prepares");
        assert!(
            deltas().await.is_empty(),
            "the gated drain reconciles the whole backlog"
        );
        drop(prepared);
        assert_eq!(
            drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        assert_generation_equals_source(&db, scope, &definition, index_id, generation, &sources)
            .await;
        db.close().await.expect("secondary test database closes");
    }

    /// A gated drain under a backlog far beyond its reach, as a stalled
    /// validation or an activation whose exact preparations ran out meets,
    /// observes and reconciles it one reach at a time: no observation holds
    /// more than [`GATED_BACKLOG_BATCHES`] batches of deltas, and the
    /// activated generation still equals its source.
    #[tokio::test]
    async fn a_gated_drain_holds_one_reach_of_a_backlog_far_beyond_it() {
        let reach = GATED_BACKLOG_BATCHES;
        // Three full reaches and a remainder.
        let entities = u64::try_from(3 * (reach + 1) + 1).expect("small count");
        let validation = is_validation as fn(&SecondaryBuildStage) -> bool;
        for (name, reached) in [
            ("secondary-gated-reach-validation", validation),
            ("secondary-gated-reach-activation", is_activation),
        ] {
            let definition = validated(
                SecondaryIndexDefinition::node_equality("User", "email")
                    .expect("node equality definition"),
            );
            let (
                db,
                gates,
                driver,
                operation_id,
                index_id,
                generation,
                mut claim_sequence,
                mut sources,
            ) = build_at_stage(name, &definition, entities, reached).await;
            let scope = DataScope::LegacyUnscoped;
            for entity_id in 0..entities {
                let after = user_properties(&format!("moved-{entity_id}@example.com"));
                mutate_source(
                    &db,
                    &driver,
                    scope,
                    IndexElementKind::Node,
                    entity_id,
                    &sources[&entity_id],
                    &after,
                )
                .await
                .expect("the write records a delta");
                sources.insert(entity_id, after);
            }
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("operation reads")
                .expect("operation exists");
            // The next preparation takes its permit over the whole backlog.
            match build_stage(&db, operation_id).await {
                SecondaryBuildStage::Validate(progress) => {
                    for _ in 0..PREPARATIONS_BEFORE_FENCE {
                        assert!(!driver.preparation_stalled(
                            &operation,
                            StallPoint::Validate(progress.cursor.clone())
                        ));
                    }
                }
                SecondaryBuildStage::Activate(_) => {
                    for _ in 0..PREPARATIONS_BEFORE_FENCE {
                        assert!(driver.activation_drains_again(&operation, None));
                    }
                }
                stage @ (SecondaryBuildStage::Scan(_) | SecondaryBuildStage::CatchUp(_)) => {
                    panic!("{name}: unexpected stage {stage:?}")
                }
            }
            let deltas =
                || generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation);
            assert_eq!(
                deltas().await.len(),
                usize::try_from(entities).expect("small count")
            );
            let largest = &gates.delta_ledgers().largest_observation;
            largest.store(0, std::sync::atomic::Ordering::Relaxed);
            let limits = one_entity_limits();
            let step =
                drive_one_with_limits(&db, &driver, operation_id, &mut claim_sequence, limits)
                    .await;
            assert!(
                deltas().await.is_empty(),
                "{name}: the gated drain reconciles the whole backlog"
            );
            let held = largest.load(std::sync::atomic::Ordering::Relaxed);
            assert!(
                held > 0 && held <= reach + 1,
                "{name}: an observation held {held} deltas of a backlog of {entities}"
            );
            if step == CommittedOperationStep::Progressed {
                assert_eq!(
                    drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                    CommittedOperationStep::Completed,
                    "{name}"
                );
            } else {
                assert_eq!(step, CommittedOperationStep::Completed, "{name}");
            }
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A gated drain that blocks within one reach of a larger backlog hands
    /// the step only that reach, and the step blocks on the same entity.
    #[tokio::test]
    async fn a_gated_drain_blocked_within_one_reach_blocks_the_step() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let entities = u64::try_from(4 * GATED_BACKLOG_BATCHES).expect("small count");
            let (
                db,
                gates,
                driver,
                operation_id,
                index_id,
                generation,
                mut claim_sequence,
                sources,
            ) = build_at_stage(
                "secondary-gated-reach-blocked",
                &definition,
                entities,
                is_activation,
            )
            .await;
            let scope = DataScope::LegacyUnscoped;
            let duplicate = user_properties("duplicate@example.com");
            for entity_id in 0..entities {
                let after = if matches!(entity_id, 1 | 2) {
                    duplicate.clone()
                } else {
                    user_properties(&format!("moved-{entity_id}@example.com"))
                };
                legacy_building_write(
                    &db,
                    &driver,
                    scope,
                    &definition,
                    index_id,
                    generation,
                    entity_id,
                    &sources[&entity_id],
                    &after,
                )
                .await;
            }
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("operation reads")
                .expect("operation exists");
            for _ in 0..PREPARATIONS_BEFORE_FENCE {
                assert!(driver.activation_drains_again(&operation, None));
            }
            let largest = &gates.delta_ledgers().largest_observation;
            largest.store(0, std::sync::atomic::Ordering::Relaxed);
            assert_eq!(
                drive_one_with_limits(
                    &db,
                    &driver,
                    operation_id,
                    &mut claim_sequence,
                    one_entity_limits()
                )
                .await,
                CommittedOperationStep::Blocked
            );
            assert!(
                largest.load(std::sync::atomic::Ordering::Relaxed) <= GATED_BACKLOG_BATCHES + 1
            );
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("blocked operation reads")
                .expect("blocked operation exists");
            assert!(matches!(
                operation.execution_state(),
                IndexOperationExecutionState::Blocked(
                    IndexOperationBlocker::UniquenessViolation {
                        first_entity_id,
                        second_entity_id,
                    }
                ) if first_entity_id.get() == 1 && second_entity_id.get() == 2
            ));
            assert_eq!(
                generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation)
                    .await
                    .len(),
                usize::try_from(entities - 2).expect("small count"),
                "only the deltas before the blocked entity were reconciled"
            );
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A step handed one reach a drain blocked in must block too: any other
    /// result is retried rather than trusted, since that reach is not every
    /// pending delta.
    #[test]
    fn a_step_over_a_blocked_reach_must_block() {
        let completed = || {
            IndexOperationStepResult::Completed(IndexOperationOutcome::Build(
                BuildOperationOutcome::Succeeded,
            ))
        };
        assert!(matches!(
            GatedDeltas::Blocked(Vec::new()).confirm(completed()),
            Err(HelixDbError::TransactionConflict(_))
        ));
        assert!(matches!(
            GatedDeltas::Every(Vec::new()).confirm(completed()),
            Ok(IndexOperationStepResult::Completed(_))
        ));
        let blocked = IndexOperationStepResult::Blocked(IndexOperationBlocker::InvalidSourceData {
            entity_kind: IndexElementKind::Node,
            entity_id: IndexEntityId::new(1),
        });
        assert!(matches!(
            GatedDeltas::Blocked(Vec::new()).confirm(blocked),
            Ok(IndexOperationStepResult::Blocked(_))
        ));
    }

    /// Writes that regrow the backlog as fast as activation's exact drains
    /// remove it end those drains at once: the permit then takes over before
    /// the backlog outgrows what it would have drained up front.
    #[tokio::test]
    async fn activation_takes_its_permit_once_its_backlog_stops_shrinking() {
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let entities = 8_u64;
        let (
            db,
            gates,
            driver,
            operation_id,
            index_id,
            generation,
            mut claim_sequence,
            mut sources,
        ) = build_at_stage(
            "secondary-activation-regrown",
            &definition,
            entities,
            is_activation,
        )
        .await;
        let scope = DataScope::LegacyUnscoped;
        let mut moved = |entity_id: u64| {
            let after = user_properties(&format!("moved-{entity_id}@example.com"));
            let before = sources.insert(entity_id, after.clone()).expect("seeded");
            (entity_id, before, after)
        };
        for (entity_id, before, after) in (0..4).map(&mut moved).collect::<Vec<_>>() {
            mutate_source(
                &db,
                &driver,
                scope,
                IndexElementKind::Node,
                entity_id,
                &before,
                &after,
            )
            .await
            .expect("the write records a delta");
        }
        let limits = one_entity_limits();
        let deltas = || generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation);
        let in_flight = gates.mutation_permit(scope).await;
        let step = tokio::time::timeout(
            Duration::from_secs(5),
            drive_one_with_limits(&db, &driver, operation_id, &mut claim_sequence, limits),
        )
        .await
        .expect("the first exact drain takes no permit");
        assert_eq!(step, CommittedOperationStep::Progressed);
        drop(in_flight);
        assert_eq!(deltas().await.len(), 3);
        // Two more writes outpace the one delta the drain removed.
        for (entity_id, before, after) in (4..6).map(&mut moved).collect::<Vec<_>>() {
            mutate_source(
                &db,
                &driver,
                scope,
                IndexElementKind::Node,
                entity_id,
                &before,
                &after,
            )
            .await
            .expect("the write records a delta");
        }
        let operation = read_operation(&db, scope, operation_id)
            .await
            .expect("operation reads")
            .expect("operation exists");
        let in_flight = gates.mutation_permit(scope).await;
        let prepared = driver.prepare_step(&db, scope, &operation, limits);
        tokio::pin!(prepared);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut prepared)
                .await
                .is_err(),
            "a backlog that did not shrink takes the permit"
        );
        drop(in_flight);
        let prepared = tokio::time::timeout(Duration::from_secs(2), prepared)
            .await
            .expect("activation takes the permit once the write commits")
            .expect("activation prepares");
        assert!(deltas().await.is_empty(), "the gated drain takes the rest");
        drop(prepared);
        assert_eq!(
            drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        assert!(
            driver.stalled_preparations.lock().is_empty()
                && driver.activation_drains.lock().is_empty(),
            "a finished build leaves no preparation state behind"
        );
        assert_generation_equals_source(&db, scope, &definition, index_id, generation, &sources)
            .await;
        db.close().await.expect("secondary test database closes");
    }

    /// An applied-state row whose entity has no pending delta survived
    /// validation, which no drain releases. Activation reports it before it
    /// takes the permit, so finding it stops no writer.
    #[tokio::test]
    async fn activation_reports_applied_state_no_drain_releases_before_its_permit() {
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let (db, gates, driver, operation_id, index_id, generation, mut claim_sequence, sources) =
            build_at_stage(
                "secondary-activation-stray-applied",
                &definition,
                3,
                is_validation,
            )
            .await;
        let scope = DataScope::LegacyUnscoped;
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            1,
            &sources[&1],
            &user_properties("pending@example.com"),
        )
        .await
        .expect("the write records a delta");
        assert_eq!(
            drive_one(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Progressed
        );
        assert!(is_activation(&build_stage(&db, operation_id).await));
        let operation = read_operation(&db, scope, operation_id)
            .await
            .expect("operation reads")
            .expect("operation exists");
        let limits = SearchIndexBackfillLimits::default().batch();
        ensure_applied_state_awaits_drains(&db, scope, &operation)
            .await
            .expect("the pending delta keeps entity 1's row for activation's drain");
        let [(delta, _)] = <[_; 1]>::try_from(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation).await,
        )
        .expect("one pending delta");
        db.delete(delta).await.expect("the delta deletes");
        let in_flight = gates.mutation_permit(scope).await;
        let error = tokio::time::timeout(
            Duration::from_secs(2),
            driver.prepare_step(&db, scope, &operation, limits),
        )
        .await
        .expect("the check runs before the permit is awaited")
        .err()
        .expect("a row no drain releases fails activation");
        assert!(
            matches!(
                &error,
                HelixDbError::IndexCatalogCorruption(message)
                    if message.contains("applied state that validation released")
            ),
            "{error}"
        );
        drop(in_flight);
        db.close().await.expect("secondary test database closes");
    }

    /// Drains under a fence resume after the last delta a committed drain
    /// reconciled, rather than stepping over every deleted delta again, and
    /// the step's own drain resumes there too.
    #[tokio::test]
    async fn gated_drains_resume_after_the_deltas_they_reconciled() {
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let ValidatedDynamicIndexDefinition::Secondary(secondary) = &definition else {
            panic!("a secondary definition");
        };
        let (db, _, driver, operation_id, index_id, generation, _, mut sources) = build_at_stage(
            "secondary-gated-drain-resume",
            &definition,
            5,
            is_activation,
        )
        .await;
        let scope = DataScope::LegacyUnscoped;
        let mut moved = |entity_id: u64| {
            let after = user_properties(&format!("moved-{entity_id}@example.com"));
            let before = sources.insert(entity_id, after.clone()).expect("seeded");
            (entity_id, before, after)
        };
        for (entity_id, before, after) in (1..4).map(&mut moved).collect::<Vec<_>>() {
            mutate_source(
                &db,
                &driver,
                scope,
                IndexElementKind::Node,
                entity_id,
                &before,
                &after,
            )
            .await
            .expect("the write records a delta");
        }
        let delta_key = |entity_id| {
            scoped_index_key(
                scope,
                ScopedKey::BuildDelta(IndexEntityStateKey {
                    index_id,
                    generation,
                    entity: IndexEntity {
                        kind: IndexElementKind::Node,
                        id: IndexEntityId::new(entity_id),
                    },
                }),
            )
        };
        let operation = read_operation(&db, scope, operation_id)
            .await
            .expect("operation reads")
            .expect("operation exists");
        let delta_keys =
            |rows: Vec<(Bytes, Bytes)>| rows.into_iter().map(|(key, _)| key).collect::<Vec<_>>();
        let deltas = delta_keys(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation).await,
        );
        let ledgers = driver.scope_gates.delta_ledgers();
        let delta_generation = delta_ledger::DeltaGeneration {
            scope,
            index_id,
            generation,
        };
        let (db_ref, operation_ref) = (&db, &operation);
        let drain = |counters| async move {
            let backlog = ledgers
                .observe(
                    db_ref,
                    delta_generation,
                    one_entity_limits(),
                    delta_ledger::Reach::Batches(GATED_BACKLOG_BATCHES),
                )
                .await
                .expect("the backlog is observed");
            drain_backlog_under_gate(
                db_ref,
                ledgers,
                delta_generation,
                operation_ref,
                counters,
                one_entity_limits(),
                AppliedStateDisposition::Release,
                backlog,
            )
            .await
            .expect("the gated drains commit")
        };
        let (counters, drained_through, observed) = drain(OperationCounters::default()).await;
        assert_eq!(counters.entities, 3, "every delta is reconciled");
        assert_eq!(drained_through, Some(delta_key(3)));
        assert!(matches!(&observed, GatedDeltas::Every(keys) if *keys == deltas));
        assert!(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation)
                .await
                .is_empty()
        );
        let (again, resume, observed) = drain(counters).await;
        assert_eq!(
            (again, resume),
            (counters, None),
            "reconciled deltas drain nothing"
        );
        assert!(matches!(observed, GatedDeltas::Every(keys) if keys.is_empty()));
        // A delta before the resume key is one the fence rules out; the
        // step's drain never reaches it, which shows where it starts, and
        // drains the one after it.
        for (entity_id, before, after) in [moved(0), moved(4)] {
            mutate_source(
                &db,
                &driver,
                scope,
                IndexElementKind::Node,
                entity_id,
                &before,
                &after,
            )
            .await
            .expect("the write records a delta");
        }
        let deltas = delta_keys(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation).await,
        );
        let transaction = db
            .begin(slatedb::IsolationLevel::SerializableSnapshot)
            .expect("transaction opens");
        // Activation's own drain, without its completion: a delta the fence
        // ruled out is one no writer recorded, which test builds reject at
        // activation (see `activation_rejects_a_delta_no_writer_recorded`).
        let mut drained_through = drained_through;
        let drain = drain_build_deltas(
            &transaction,
            scope,
            &operation,
            secondary,
            &mut BatchAccounting::new(counters, one_entity_limits()),
            AppliedStateDisposition::Release,
            &deltas,
            &mut drained_through,
        )
        .await
        .expect("the step stages");
        assert!(matches!(drain, DeltaDrain::Drained), "{drain:?}");
        transaction.commit().await.expect("the drain commits");
        let [(remaining, _)] = <[_; 1]>::try_from(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation).await,
        )
        .expect("one delta is left");
        assert_eq!(
            remaining,
            delta_key(0),
            "only the delta before the resume key"
        );
        db.close().await.expect("secondary test database closes");
    }

    /// Writes that commit while a catch-up step awaits the gate can take its
    /// backlog past the gated reach. The step observes the backlog again once
    /// the gate is held, releases it, and reconciles by exact keys, so it
    /// never stalls writers for more than that reach.
    #[tokio::test]
    async fn a_backlog_grown_past_the_reach_while_awaiting_the_gate_releases_it() {
        let db = test_db("secondary-catch-up-reach-recheck").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let entities = 10_u64;
        for entity_id in 0..entities {
            let properties = user_properties(&format!("seed-{entity_id}@example.com"));
            put_source(&db, scope, IndexElementKind::Node, entity_id, &properties).await;
        }
        let (operation_id, index_id, generation) =
            create_build(&db, scope, &definition, entities - 1).await;
        let gates = Arc::new(IndexScopeGates::default());
        let driver = SecondaryIndexDriver::new(Arc::clone(&gates));
        let mut claim_sequence = 1;
        let operation = drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
        let limits = one_entity_limits();
        for entity_id in 0..2 {
            mutate_source(
                &db,
                &driver,
                scope,
                IndexElementKind::Node,
                entity_id,
                &user_properties(&format!("seed-{entity_id}@example.com")),
                &user_properties(&format!("updated-{entity_id}@example.com")),
            )
            .await
            .expect("update records one build delta");
        }

        let in_flight = gates.mutation_permit(scope).await;
        let prepared = driver.prepare_step(&db, scope, &operation, limits);
        tokio::pin!(prepared);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut prepared)
                .await
                .is_err(),
            "a backlog within the gated reach waits for the in-flight writes"
        );
        for entity_id in 2..entities {
            mutate_source(
                &db,
                &driver,
                scope,
                IndexElementKind::Node,
                entity_id,
                &user_properties(&format!("seed-{entity_id}@example.com")),
                &user_properties(&format!("updated-{entity_id}@example.com")),
            )
            .await
            .expect("an in-flight write commits while the step waits");
        }
        drop(in_flight);
        let prepared = tokio::time::timeout(Duration::from_secs(2), prepared)
            .await
            .expect("the step acquires the gate once the writes commit")
            .expect("the step prepares");
        tokio::time::timeout(Duration::from_secs(2), gates.mutation_permit(scope))
            .await
            .expect("an exact catch-up step holds no scope permit");
        assert_eq!(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation)
                .await
                .len(),
            usize::try_from(entities).expect("entity count fits usize"),
            "nothing drains under the gate once the backlog is beyond its reach"
        );
        drop(prepared);
        db.close().await.expect("secondary test database closes");
    }

    /// A delta larger than a whole batch's input budget, in a backlog beyond
    /// the gated reach, blocks the build as oversized instead of handing
    /// exact catch-up an empty batch.
    #[tokio::test]
    async fn a_delta_larger_than_the_gated_reach_blocks_as_oversized() {
        let db = test_db("secondary-oversized-first-delta").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let wide = user_properties(&format!("{}@example.com", "w".repeat(4096)));
        put_source(&db, scope, IndexElementKind::Node, 0, &wide).await;
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
        // The delta keeps the wide before-image.
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            0,
            &wide,
            &user_properties("narrow@example.com"),
        )
        .await
        .expect("update records one build delta");
        let input_limit = 64;
        let deltas =
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation).await;
        let [(key, value)] = deltas.as_slice() else {
            panic!("one delta is pending: {deltas:?}");
        };
        let reach = u64::try_from(GATED_BACKLOG_BATCHES).expect("reach fits u64");
        assert!(
            u64::try_from(key.len() + value.len()).expect("row fits u64") > input_limit * reach,
            "the delta alone exceeds the gated reach"
        );

        let generous = 8 * 1024 * 1024;
        assert_eq!(
            drive_one_with_limits(
                &db,
                &driver,
                operation_id,
                &mut claim_sequence,
                batch_limits(1024, input_limit, 4096, generous),
            )
            .await,
            CommittedOperationStep::Blocked
        );
        let operation = read_operation(&db, scope, operation_id)
            .await
            .expect("secondary operation is readable")
            .expect("secondary operation exists");
        assert!(
            matches!(
                operation.execution_state(),
                IndexOperationExecutionState::Blocked(IndexOperationBlocker::OversizedEntity {
                    entity_kind: IndexElementKind::Node,
                    entity_id,
                    observed,
                    ..
                }) if entity_id.get() == 0 && *observed > input_limit * reach
            ),
            "{:?}",
            operation.execution_state()
        );
        db.close().await.expect("secondary test database closes");
    }

    #[tokio::test]
    async fn cleanup_deletes_an_indivisible_bitmap_larger_than_the_input_limit() {
        let db = test_db("secondary-oversized-cleanup-row").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        put_source(
            &db,
            scope,
            IndexElementKind::Node,
            0,
            &user_properties("oversized@example.com"),
        )
        .await;
        let (build_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        assert_eq!(
            drive_to_terminal(&db, &driver, build_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        let receipt = drop_index_operation(&db, scope, &definition)
            .await
            .expect("oversized cleanup is enqueued");
        let IndexDdlReceipt::Accepted {
            operation_id: drop_id,
            ..
        } = receipt
        else {
            panic!("active secondary drop enqueues cleanup");
        };
        let tiny_limits = SearchIndexBatchLimits::try_new(
            std::num::NonZeroUsize::new(1).expect("one is positive"),
            std::num::NonZeroU64::new(1).expect("one is positive"),
            std::num::NonZeroU64::new(1).expect("one is positive"),
            std::num::NonZeroU64::new(1024).expect("one kibibyte is positive"),
            std::num::NonZeroU64::new(1).expect("one is positive"),
        )
        .expect("tiny limits are internally consistent");
        assert_eq!(
            drive_one_with_limits(&db, &driver, drop_id, &mut claim_sequence, tiny_limits,).await,
            CommittedOperationStep::Progressed
        );
        assert!(generation_rows(
            &db,
            scope,
            RecordKind::SecondaryEqualityBitmap,
            index_id,
            generation,
        )
        .await
        .is_empty());
        let operation = read_operation(&db, scope, drop_id)
            .await
            .expect("progressed cleanup is readable")
            .expect("progressed cleanup exists");
        assert!(matches!(
            operation.progress(),
            IndexOperationProgress::SecondaryCleanup(SecondaryCleanupProgress::DeleteEntries(
                PrefixScanProgress {
                    cursor: Some(_),
                    ..
                }
            ))
        ));
        db.close().await.expect("secondary test database closes");
    }

    #[tokio::test]
    async fn oversized_v4_bitmap_cleanup_survives_reopen_at_default_limit() {
        let default_limits = SearchIndexBackfillLimits::default().batch();
        let input_limit = usize::try_from(default_limits.max_input_bytes().get())
            .expect("default input limit fits usize");
        let mut ids = roaring::RoaringTreemap::new();
        let mut ordinal = 0_u64;
        while ids.serialized_size() <= input_limit {
            for _ in 0..100_000 {
                ids.insert(ordinal << 16);
                ordinal += 1;
            }
            assert!(
                ordinal <= 2_000_000,
                "sparse bitmap exceeds its generation bound"
            );
        }
        let oversized = SecondaryEqualityBitmapValue::new(ids).encode();
        assert!(oversized.len() > input_limit);

        let scopes = [
            DataScope::LegacyUnscoped,
            DataScope::Tenant(crate::encoding::v2::keys::scope::TenantId::from_u128(
                u128::from_be_bytes([0xFD; 16]),
            )),
        ];
        for (case, scope) in scopes.into_iter().enumerate() {
            let store = Arc::new(InMemory::new());
            let database = format!("secondary-default-oversized-cleanup-{case}");
            let db = Db::builder(database.as_str(), store.clone())
                .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
                .build()
                .await
                .expect("oversized cleanup database opens");
            bootstrap_writer(&db)
                .await
                .expect("oversized cleanup database bootstraps");
            let definition = validated(
                SecondaryIndexDefinition::node_equality("User", "email")
                    .expect("node equality definition"),
            );
            put_source(
                &db,
                scope,
                IndexElementKind::Node,
                0,
                &user_properties("oversized@example.com"),
            )
            .await;
            let (build_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            assert_eq!(
                drive_to_terminal(&db, &driver, build_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            let rows = generation_rows(
                &db,
                scope,
                RecordKind::SecondaryEqualityBitmap,
                index_id,
                generation,
            )
            .await;
            assert_eq!(rows.len(), 1);
            db.put(&rows[0].0, oversized.clone())
                .await
                .expect("oversized bitmap replaces the built row");
            let IndexDdlReceipt::Accepted {
                operation_id: drop_id,
                ..
            } = drop_index_operation(&db, scope, &definition)
                .await
                .expect("oversized cleanup is enqueued")
            else {
                panic!("active secondary drop enqueues cleanup")
            };
            assert_eq!(
                drive_one_with_limits(&db, &driver, drop_id, &mut claim_sequence, default_limits,)
                    .await,
                CommittedOperationStep::Progressed
            );
            db.close()
                .await
                .expect("oversized cleanup closes after its first checkpoint");

            let db = Db::builder(database.as_str(), store)
                .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
                .build()
                .await
                .expect("oversized cleanup database reopens");
            bootstrap_writer(&db)
                .await
                .expect("reopened oversized cleanup database bootstraps");
            assert_eq!(
                drive_to_terminal(&db, &driver, drop_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            for kind in [
                RecordKind::SecondaryEqualityBitmap,
                RecordKind::BuildDelta,
                RecordKind::AppliedState,
            ] {
                assert!(
                    generation_rows(&db, scope, kind, index_id, generation)
                        .await
                        .is_empty(),
                    "terminal cleanup removes {kind:?} rows"
                );
            }
            assert!(matches!(
                read_index(&db, scope, &definition).await.state(),
                IndexStateV2::Dropped { .. }
            ));
            db.close().await.expect("oversized cleanup database closes");
        }
    }

    /// Only stores below version 8 clean up a dropped generation row by row;
    /// a store holding a unique edge index is at version 10 and leaves the
    /// rows to compaction, so this covers the unique node lane.
    #[tokio::test]
    async fn cleanup_still_blocks_an_oversized_non_bitmap_row() {
        let db = test_db("secondary-oversized-non-bitmap-cleanup-row").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_unique_equality("User", "email")
                .expect("unique node equality definition"),
        );
        put_source(
            &db,
            scope,
            IndexElementKind::Node,
            0,
            &user_properties("oversized@example.com"),
        )
        .await;
        let (build_id, _, _) = create_build(&db, scope, &definition, 0).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        assert_eq!(
            drive_to_terminal(&db, &driver, build_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        let IndexDdlReceipt::Accepted {
            operation_id: drop_id,
            ..
        } = drop_index_operation(&db, scope, &definition)
            .await
            .expect("oversized cleanup is enqueued")
        else {
            panic!("active secondary drop enqueues cleanup");
        };
        let tiny_limits = SearchIndexBatchLimits::try_new(
            std::num::NonZeroUsize::new(1).expect("one is positive"),
            std::num::NonZeroU64::new(1).expect("one is positive"),
            std::num::NonZeroU64::new(1).expect("one is positive"),
            std::num::NonZeroU64::new(1024).expect("one kibibyte is positive"),
            std::num::NonZeroU64::new(1).expect("one is positive"),
        )
        .expect("tiny limits are internally consistent");

        assert_eq!(
            drive_one_with_limits(&db, &driver, drop_id, &mut claim_sequence, tiny_limits).await,
            CommittedOperationStep::Blocked
        );
        let operation = read_operation(&db, scope, drop_id)
            .await
            .expect("blocked cleanup is readable")
            .expect("blocked cleanup exists");
        assert!(matches!(
            operation.execution_state(),
            IndexOperationExecutionState::Blocked(IndexOperationBlocker::OversizedEntity {
                entity_kind: IndexElementKind::Node,
                entity_id,
                observed,
                limit: 1,
            }) if entity_id.get() == 0 && *observed > 1
        ));
        db.close().await.expect("secondary test database closes");
    }

    #[tokio::test]
    async fn source_upper_bound_uses_the_exclusive_allocator_watermark() {
        let db = test_db("secondary-source-upper-bound").await;
        let scope = DataScope::Tenant(crate::encoding::v2::keys::scope::TenantId::from_u128(7));
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let ValidatedDynamicIndexDefinition::Secondary(definition) = &definition else {
            unreachable!("test definition is secondary");
        };

        assert_eq!(
            capture_source_upper_bound(&db, scope, definition)
                .await
                .expect("fresh-store source ceiling is valid"),
            source_cursor(scope, IndexElementKind::Node, 0)
        );
        db.put(
            DataKey::Global {
                kind: GlobalKeyKind::Metadata(MetadataKey::next_node_id_key()),
            }
            .to_bytes(),
            Bytes::copy_from_slice(&IdAllocationWatermarkValue::new(8).encode()),
        )
        .await
        .expect("exclusive node watermark is written");
        assert_eq!(
            capture_source_upper_bound(&db, scope, definition)
                .await
                .expect("leased source ceiling is valid"),
            source_cursor(scope, IndexElementKind::Node, 7)
        );

        let edge_definition = validated(
            SecondaryIndexDefinition::edge_equality("FOLLOWS", "kind")
                .expect("edge equality definition"),
        );
        let ValidatedDynamicIndexDefinition::Secondary(edge_definition) = &edge_definition else {
            unreachable!("test definition is secondary");
        };
        db.put(
            DataKey::Global {
                kind: GlobalKeyKind::Metadata(MetadataKey::next_edge_id_key()),
            }
            .to_bytes(),
            Bytes::copy_from_slice(&IdAllocationWatermarkValue::new(5).encode()),
        )
        .await
        .expect("exclusive edge watermark is written");
        assert_eq!(
            capture_source_upper_bound(&db, scope, edge_definition)
                .await
                .expect("leased edge source ceiling is valid"),
            source_cursor(scope, IndexElementKind::Edge, 4)
        );
        db.close().await.expect("secondary test database closes");
    }

    #[tokio::test]
    async fn building_mutation_coalesces_delta_and_catch_up_rereads_authoritative_state() {
        let db = test_db("secondary-build-delta-catch-up").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let before = user_properties("before@example.com");
        put_source(&db, scope, IndexElementKind::Node, 0, &before).await;
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;

        assert_eq!(
            drive_one(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Progressed
        );
        let after = user_properties("after@example.com");
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            0,
            &before,
            &after,
        )
        .await
        .expect("building mutation stores its delta atomically");
        assert_eq!(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation,)
                .await
                .len(),
            1
        );

        assert_eq!(
            drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        assert!(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation,)
                .await
                .is_empty()
        );
        assert!(
            generation_rows(&db, scope, RecordKind::AppliedState, index_id, generation,)
                .await
                .is_empty()
        );
        let ValidatedDynamicIndexDefinition::Secondary(secondary_definition) = &definition else {
            unreachable!("test definition is secondary");
        };
        let expected_key = secondary_entry_key(
            scope,
            index_id,
            generation,
            secondary_definition,
            canonical_value(secondary_definition, &after, IndexEntityId::initial())
                .expect("updated value is supported")
                .expect("updated value is indexed"),
            IndexEntityId::initial(),
        )
        .expect("expected active entry key is valid");
        assert!(db
            .get(expected_key)
            .await
            .expect("updated active entry is readable")
            .is_some());
        db.close().await.expect("secondary test database closes");
    }

    /// An entity whose value is too long to index can still be deleted while
    /// a build runs, and catch-up never removes the key that value could not
    /// have had.
    #[tokio::test]
    async fn catch_up_skips_previous_values_storage_could_not_index() {
        for definition in [
            SecondaryIndexDefinition::node_equality("User", "email"),
            SecondaryIndexDefinition::node_unique_equality("User", "email"),
            SecondaryIndexDefinition::edge_unique_equality("User", "email"),
            SecondaryIndexDefinition::node_range("User", "email"),
        ] {
            let definition = validated(definition.expect("test definition is valid"));
            let kind = definition.identity().element_kind();
            let db = build_test_db("secondary-build-delta-unindexable", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let before = user_properties(&"x".repeat(70_000));
            put_source(&db, scope, kind, 0, &before).await;
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            mutate_source(&db, &driver, scope, kind, 0, &before, &[])
                .await
                .expect("an unindexable entity can be deleted during a build");
            assert_eq!(
                generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation)
                    .await
                    .len(),
                1
            );

            let mut claim_sequence = 1;
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            for kind in [RecordKind::BuildDelta, RecordKind::AppliedState] {
                assert!(generation_rows(&db, scope, kind, index_id, generation)
                    .await
                    .is_empty());
            }
            db.close().await.expect("secondary test database closes");
        }
    }

    /// An entity whose value an index cannot hold at all, too large for the
    /// format or of an unsupported type, blocks a build over it, yet can
    /// still be fixed or deleted while that build exists.
    #[tokio::test]
    async fn values_an_index_cannot_hold_can_be_fixed_while_its_build_is_blocked() {
        for (definition, value) in [
            (
                SecondaryIndexDefinition::node_equality("User", "email"),
                PropertyValue::String("x".repeat(1_100_000)),
            ),
            (
                SecondaryIndexDefinition::node_range("User", "email"),
                PropertyValue::Bool(true),
            ),
        ] {
            let db = test_db("secondary-blocked-source-fix").await;
            let scope = DataScope::LegacyUnscoped;
            let definition = validated(definition.expect("test definition is valid"));
            let before = vec![
                Property::string("$label", "User"),
                Property::new("email", value),
            ];
            put_source(&db, scope, IndexElementKind::Node, 0, &before).await;
            let (operation_id, _, _) = create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            assert!(matches!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Blocked
            ));
            let fixed = user_properties("fixed@example.com");
            mutate_source(
                &db,
                &driver,
                scope,
                IndexElementKind::Node,
                0,
                &before,
                &fixed,
            )
            .await
            .expect("the blocking value can be replaced");
            mutate_source(&db, &driver, scope, IndexElementKind::Node, 0, &fixed, &[])
                .await
                .expect("the entity can then be deleted");
            db.close().await.expect("secondary test database closes");
        }
    }

    #[tokio::test]
    async fn driver_owned_catch_up_executes_the_legacy_exact_delta_contract() {
        let db = test_db("secondary-driver-owned-catch-up").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let before = user_properties("before@example.com");
        put_source(&db, scope, IndexElementKind::Node, 0, &before).await;
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;

        assert_eq!(
            drive_one(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Progressed
        );
        let after = user_properties("after@example.com");
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            0,
            &before,
            &after,
        )
        .await
        .expect("building mutation stores one durable delta");
        let operation = read_operation(&db, scope, operation_id)
            .await
            .expect("catch-up operation is readable")
            .expect("catch-up operation exists");
        assert!(matches!(
            operation.progress(),
            IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(
                SecondaryBuildStage::CatchUp(_)
            ))
        ));

        let transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("driver-owned catch-up transaction begins");
        driver
            .step(
                &db,
                &transaction,
                scope,
                &operation,
                DriverPreparation::Nothing,
                one_entity_limits(),
            )
            .await
            .expect("driver-owned catch-up executes");
        transaction
            .commit()
            .await
            .expect("driver-owned catch-up commits");

        assert!(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation,)
                .await
                .is_empty()
        );
        db.close().await.expect("secondary test database closes");
    }

    #[tokio::test]
    async fn driver_owned_catch_up_stops_before_the_next_indivisible_write_plan() {
        let db = test_db("secondary-driver-owned-catch-up-output-boundary").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let first_before = user_properties("first-before@example.com");
        let second_before = user_properties("second-before@example.com");
        put_source(&db, scope, IndexElementKind::Node, 0, &first_before).await;
        put_source(&db, scope, IndexElementKind::Node, 1, &second_before).await;
        let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 1).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        assert_eq!(
            drive_one(&db, &driver, operation_id, &mut claim_sequence).await,
            CommittedOperationStep::Progressed
        );

        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            0,
            &first_before,
            &user_properties("first-after@example.com"),
        )
        .await
        .expect("first mutation stores a delta");
        mutate_source(
            &db,
            &driver,
            scope,
            IndexElementKind::Node,
            1,
            &second_before,
            &user_properties("second-after@example.com"),
        )
        .await
        .expect("second mutation stores a delta");
        let operation = read_operation(&db, scope, operation_id)
            .await
            .expect("catch-up operation is readable")
            .expect("catch-up operation exists");
        let transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("bounded catch-up transaction begins");
        let one_update_limits = SearchIndexBatchLimits::try_new(
            std::num::NonZeroUsize::new(2).expect("two entities are positive"),
            std::num::NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
            std::num::NonZeroU64::new(4).expect("four writes are positive"),
            std::num::NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
            std::num::NonZeroU64::new(1024 * 1024).expect("one MiB is positive"),
        )
        .expect("one-update limits are internally consistent");
        let execution = driver
            .step(
                &db,
                &transaction,
                scope,
                &operation,
                DriverPreparation::Nothing,
                one_update_limits,
            )
            .await
            .expect("bounded driver-owned catch-up executes");
        assert!(
            matches!(
                execution.result(),
                IndexOperationStepResult::Progressed(IndexOperationProgress::SecondaryBuild(
                    SecondaryBuildProgress::Constructing(SecondaryBuildStage::CatchUp(_))
                ))
            ),
            "a drain the output budget stops stays in catch-up"
        );
        transaction
            .commit()
            .await
            .expect("bounded driver-owned catch-up commits");

        assert_eq!(
            generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation,)
                .await
                .len(),
            1,
            "the second indivisible reconciliation remains durable"
        );
        db.close().await.expect("secondary test database closes");
    }

    #[tokio::test]
    async fn unique_catch_up_observes_earlier_writes_in_the_same_batch() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-catch-up-batch-conflict", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let first_before = user_properties("first@example.com");
            let second_before = user_properties("second@example.com");
            put_source(&db, scope, kind, 0, &first_before).await;
            put_source(&db, scope, kind, 1, &second_before).await;
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 1).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;

            assert_eq!(
                drive_one(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Progressed
            );
            // Writers now reject the second write (see
            // `a_building_unique_index_rejects_a_write_duplicating_a_value_it_holds`);
            // a build that began before they claimed values may still hold both.
            let duplicate = user_properties("duplicate@example.com");
            for (entity_id, before) in [(0, &first_before), (1, &second_before)] {
                legacy_building_write(
                    &db,
                    &driver,
                    scope,
                    &definition,
                    index_id,
                    generation,
                    entity_id,
                    before,
                    &duplicate,
                )
                .await;
            }

            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Blocked
            );
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("blocked unique operation is readable")
                .expect("blocked unique operation exists");
            assert!(matches!(
                operation.execution_state(),
                IndexOperationExecutionState::Blocked(
                    IndexOperationBlocker::UniquenessViolation {
                        first_entity_id,
                        second_entity_id,
                    }
                ) if first_entity_id.get() == 0 && second_entity_id.get() == 1
            ));
            db.close().await.expect("secondary test database closes");
        }
    }

    #[tokio::test]
    async fn unique_build_and_active_mutation_report_exact_conflicting_entity_ids() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-build-conflict", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let duplicate = user_properties("duplicate@example.com");
            put_source(&db, scope, kind, 0, &duplicate).await;
            put_source(&db, scope, kind, 1, &duplicate).await;
            let (operation_id, _, _) = create_build(&db, scope, &definition, 1).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;

            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Blocked,
                "{kind:?}"
            );
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("blocked unique operation is readable")
                .expect("blocked unique operation exists");
            assert!(matches!(
                operation.execution_state(),
                IndexOperationExecutionState::Blocked(
                    IndexOperationBlocker::UniquenessViolation {
                        first_entity_id,
                        second_entity_id,
                    }
                ) if first_entity_id.get() == 0 && second_entity_id.get() == 1
            ));
            assert!(matches!(
                read_index(&db, scope, &definition).await.state(),
                IndexStateV2::Building { .. }
            ));
            db.close().await.expect("secondary test database closes");

            let db = build_test_db("secondary-unique-active-conflict", &definition).await;
            put_source(&db, scope, kind, 0, &duplicate).await;
            let (operation_id, _, _) = create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed,
                "{kind:?}"
            );
            let conflict = mutate_source(&db, &driver, scope, kind, 1, &[], &duplicate).await;
            assert!(
                matches!(
                    &conflict,
                    Err(HelixDbError::UniqueConstraintViolation {
                        element,
                        existing_id: 0,
                        attempted_id: 1,
                        ..
                    }) if *element == kind.into()
                ),
                "{conflict:?}"
            );
            assert!(db
                .get(source_key(scope, kind, 1))
                .await
                .expect("conflicting source row lookup succeeds")
                .is_none());
            // A distinct value on a second entity commits beside the first.
            mutate_source(
                &db,
                &driver,
                scope,
                kind,
                1,
                &[],
                &user_properties("distinct@example.com"),
            )
            .await
            .expect("a distinct unique value commits");
            db.close().await.expect("secondary test database closes");
        }
    }

    /// The unique `User.email` index on `kind`'s rows.
    fn unique_definition(kind: IndexElementKind) -> ValidatedDynamicIndexDefinition {
        validated(
            match kind {
                IndexElementKind::Node => {
                    SecondaryIndexDefinition::node_unique_equality("User", "email")
                }
                IndexElementKind::Edge => {
                    SecondaryIndexDefinition::edge_unique_equality("User", "email")
                }
            }
            .expect("unique definition"),
        )
    }

    /// Opens a fixture store `definition` can be built in. A unique edge
    /// index raises the store to version 10, which only a store admitted to
    /// version 8 accepts, and admitting moves label reads to exact keys, so
    /// it happens before any source row is written.
    async fn build_test_db(name: &str, definition: &ValidatedDynamicIndexDefinition) -> Db {
        let db = test_db(name).await;
        if matches!(
            definition,
            ValidatedDynamicIndexDefinition::Secondary(
                ValidatedSecondaryIndexDefinition::EdgeEquality { unique: true, .. }
            )
        ) {
            crate::index_lifecycle::dropped::admit_fixture(&db).await;
        }
        db
    }

    fn rejects_duplicate(result: &Result<()>, existing: u64, attempted: u64) -> bool {
        matches!(
            result,
            Err(HelixDbError::UniqueConstraintViolation {
                existing_id,
                attempted_id,
                ..
            }) if *existing_id == existing && *attempted_id == attempted
        )
    }

    /// From the moment a unique build has indexed a value, a write that
    /// duplicates it fails with the same error an Active index returns, and
    /// commits nothing: no source row and no build delta.
    #[tokio::test]
    async fn a_building_unique_index_rejects_a_write_duplicating_a_value_it_holds() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-build-rejects-duplicates", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let taken = user_properties("taken@example.com");
            put_source(&db, scope, kind, 0, &taken).await;
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            let stages: [fn(&SecondaryBuildStage) -> bool; 2] = [
                |stage| matches!(stage, SecondaryBuildStage::CatchUp(_)),
                |stage| matches!(stage, SecondaryBuildStage::Validate(_)),
            ];
            for (attempted, reached) in (1_u64..).zip(stages) {
                drive_until_stage(&db, &driver, operation_id, &mut claim_sequence, reached).await;
                let result = mutate_source(&db, &driver, scope, kind, attempted, &[], &taken).await;
                assert!(rejects_duplicate(&result, 0, attempted), "{result:?}");
                assert!(db
                    .get(source_key(scope, kind, attempted))
                    .await
                    .expect("source lookup succeeds")
                    .is_none());
                assert!(
                    generation_rows(&db, scope, RecordKind::BuildDelta, index_id, generation)
                        .await
                        .is_empty(),
                    "a rejected write records no delta"
                );
            }
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A write cannot see a value held only by a row the scan has not reached:
    /// there is no entry to find yet. That duplicate still blocks the build
    /// when the scan meets it, naming the writer's entity first.
    #[tokio::test]
    async fn a_duplicate_of_a_row_the_scan_has_not_reached_still_blocks_the_build() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-build-unscanned-duplicate", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            put_source(&db, scope, kind, 0, &user_properties("first@example.com")).await;
            let unscanned = user_properties("unscanned@example.com");
            put_source(&db, scope, kind, 1, &unscanned).await;
            let (operation_id, _, _) = create_build(&db, scope, &definition, 1).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            assert_eq!(
                drive_one_with_limits(
                    &db,
                    &driver,
                    operation_id,
                    &mut claim_sequence,
                    one_entity_limits()
                )
                .await,
                CommittedOperationStep::Progressed,
                "the first scan step reaches entity 0 only"
            );
            mutate_source(&db, &driver, scope, kind, 2, &[], &unscanned)
                .await
                .expect("no entry names the unscanned value yet");
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Blocked
            );
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("blocked operation is readable")
                .expect("blocked operation exists");
            assert!(matches!(
                operation.execution_state(),
                IndexOperationExecutionState::Blocked(IndexOperationBlocker::UniquenessViolation {
                    first_entity_id,
                    second_entity_id,
                }) if first_entity_id.get() == 2 && second_entity_id.get() == 1
            ));
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A value released by one entity can be claimed by another during the
    /// build, before or after the scan reaches the claimant, without ever
    /// blocking the build; the activated generation matches the source.
    #[tokio::test]
    async fn a_value_moving_between_entities_during_a_build_never_blocks_it() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-build-value-move", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let mut sources = BTreeMap::new();
            for (entity_id, email) in [(0, "a@example.com"), (1, "b@example.com")] {
                let properties = user_properties(email);
                put_source(&db, scope, kind, entity_id, &properties).await;
                sources.insert(entity_id, properties);
            }
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 1).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            assert_eq!(
                drive_one_with_limits(
                    &db,
                    &driver,
                    operation_id,
                    &mut claim_sequence,
                    one_entity_limits()
                )
                .await,
                CommittedOperationStep::Progressed
            );
            // Entity 0 is scanned and moves off its value; unscanned entity 1
            // takes it, then entity 0 takes entity 1's old value.
            for (entity_id, email) in [
                (0, "c@example.com"),
                (1, "a@example.com"),
                (0, "b@example.com"),
            ] {
                let after = user_properties(email);
                mutate_source(
                    &db,
                    &driver,
                    scope,
                    kind,
                    entity_id,
                    &sources[&entity_id],
                    &after,
                )
                .await
                .expect("a released value is free to claim");
                sources.insert(entity_id, after);
            }
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Two writers that claim one value during a build in overlapping
    /// transactions both read its entry, so only the first commits.
    #[tokio::test]
    async fn concurrent_writers_claiming_one_value_during_a_build_admit_exactly_one() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-build-concurrent-claims", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            put_source(&db, scope, kind, 0, &user_properties("seed@example.com")).await;
            let (operation_id, _, _) = create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
            let shared = user_properties("shared@example.com");
            let mut staged = delta_ledger::StagedBuildDeltas::default();
            let first = db
                .begin(IsolationLevel::SerializableSnapshot)
                .expect("first writer begins");
            let second = db
                .begin(IsolationLevel::SerializableSnapshot)
                .expect("second writer begins");
            for (transaction, entity_id) in [(&first, 1), (&second, 2)] {
                let mutations = load_mutation_set(transaction, scope)
                    .await
                    .expect("mutation catalog loads");
                staged.append(
                    maintain_entity(
                        transaction,
                        scope,
                        &mutations,
                        kind,
                        entity_id,
                        &[],
                        &shared,
                    )
                    .await
                    .expect("each writer's snapshot shows the value free"),
                );
                transaction
                    .put(
                        source_key(scope, kind, entity_id),
                        encode_properties(&shared),
                    )
                    .expect("source row stages");
            }
            first.commit().await.expect("the first claim commits");
            assert!(
                second.commit().await.is_err(),
                "{kind:?}: the second claim conflicts with the first"
            );
            driver.scope_gates.delta_ledgers().record(staged);
            assert!(rejects_duplicate(
                &mutate_source(&db, &driver, scope, kind, 2, &[], &shared).await,
                1,
                2
            ));
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed,
                "{kind:?}"
            );
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A claim whose owner moved off the value without releasing it, as a
    /// write made before writers claimed during builds left it, is stale: a
    /// writer that wants the value takes it over, and the owner's pending
    /// delta reconciles without deleting the new claim.
    #[tokio::test]
    async fn a_write_takes_over_a_stale_claim_whose_owner_moved_off() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-build-stale-claim", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let taken = user_properties("taken@example.com");
            put_source(&db, scope, kind, 0, &taken).await;
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;

            // Entity 0 moves off its value the way a pre-claim write did, leaving
            // its claim in place.
            let moved = user_properties("moved@example.com");
            legacy_building_write(
                &db,
                &driver,
                scope,
                &definition,
                index_id,
                generation,
                0,
                &taken,
                &moved,
            )
            .await;
            mutate_source(&db, &driver, scope, kind, 1, &[], &taken)
                .await
                .expect("a stale claim is taken over");
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            let sources = BTreeMap::from([(0, moved), (1, taken)]);
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Asserts a building unique generation holds exactly one entry per entity
    /// in `holders`, for that entity's value.
    async fn assert_unique_claims(
        db: &Db,
        scope: DataScope,
        definition: &ValidatedDynamicIndexDefinition,
        index_id: IndexId,
        generation: IndexGenerationId,
        holders: &[(u64, &[Property])],
    ) {
        let ValidatedDynamicIndexDefinition::Secondary(secondary) = definition else {
            unreachable!("secondary fixture is type-checked")
        };
        let expected = holders
            .iter()
            .map(|&(entity_id, properties)| {
                let entity = IndexEntityId::new(entity_id);
                let value = canonical_value(secondary, properties, entity)
                    .expect("fixture value is supported")
                    .expect("fixture value is indexed");
                let key =
                    secondary_entry_key(scope, index_id, generation, secondary, value, entity)
                        .expect("fixture entry key validates");
                (key, entity_id)
            })
            .collect::<BTreeMap<_, _>>();
        let actual = generation_rows(db, scope, RecordKind::SecondaryEntry, index_id, generation)
            .await
            .into_iter()
            .map(|(key, value)| {
                let owner = decode_secondary_entry_value(
                    index_id,
                    generation,
                    definition_lane(secondary),
                    &value,
                )
                .expect("generation entry decodes");
                (key, owner.get())
            })
            .collect::<BTreeMap<_, _>>();
        assert_eq!(actual, expected, "the building generation's claims");
    }

    /// Reads one entity's build delta before-image and applied-state row.
    async fn entity_lifecycle_rows(
        db: &Db,
        scope: DataScope,
        index_id: IndexId,
        generation: IndexGenerationId,
        kind: IndexElementKind,
        entity_id: u64,
    ) -> (Option<CoalescedBuildDeltaState>, bool) {
        let state_key = IndexEntityStateKey {
            index_id,
            generation,
            entity: IndexEntity {
                kind,
                id: IndexEntityId::new(entity_id),
            },
        };
        let delta_key = scoped_index_key(scope, ScopedKey::BuildDelta(state_key));
        let delta = db.get(&delta_key).await.expect("delta reads").map(|value| {
            decode_delta(scope, &delta_key, &value)
                .expect("delta decodes")
                .1
                .state
        });
        let applied = db
            .get(scoped_index_key(scope, ScopedKey::AppliedState(state_key)))
            .await
            .expect("applied state reads")
            .is_some();
        (delta, applied)
    }

    /// A write that moves a reconciled entity leaves the generation holding
    /// only its new claim: the old entry is released, its applied-state row
    /// deleted, and the delta's before-image is the claimed value. A binary
    /// that predates claims then reconciles a later write from that image,
    /// so it releases the claim instead of leaving it without an owner.
    #[tokio::test]
    async fn a_moved_claim_is_released_by_a_later_pre_claim_write() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-build-claim-rollback-move", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let ValidatedDynamicIndexDefinition::Secondary(secondary) = &definition else {
                panic!("a secondary definition");
            };
            let seed = user_properties("seed@example.com");
            put_source(&db, scope, kind, 0, &seed).await;
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
            assert!(
                entity_lifecycle_rows(&db, scope, index_id, generation, kind, 0)
                    .await
                    .1,
                "the scan recorded the entity"
            );

            let claimed = user_properties("claimed@example.com");
            mutate_source(&db, &driver, scope, kind, 0, &seed, &claimed)
                .await
                .expect("the move claims its new value");
            let (delta, applied) =
                entity_lifecycle_rows(&db, scope, index_id, generation, kind, 0).await;
            assert_eq!(
                delta,
                Some(CoalescedBuildDeltaState::SecondaryBefore(
                    canonical_value(secondary, &claimed, IndexEntityId::new(0))
                        .expect("claimed value is canonical")
                ))
            );
            assert!(!applied, "the move deletes the applied-state row");
            assert_unique_claims(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &[(0, &claimed)],
            )
            .await;

            // A binary without claims moves the entity again, then deletes it.
            let later = user_properties("later@example.com");
            for (before, after) in [(&claimed, &later), (&later, &Vec::new())] {
                legacy_building_write(
                    &db,
                    &driver,
                    scope,
                    &definition,
                    index_id,
                    generation,
                    0,
                    before,
                    after,
                )
                .await;
            }
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &BTreeMap::new(),
            )
            .await;
            mutate_source(&db, &driver, scope, kind, 1, &[], &claimed)
                .await
                .expect("no orphan claim holds the value after activation");
            db.close().await.expect("secondary test database closes");
        }
    }

    /// An insert's claim is recorded as its delta's before-image, so a binary
    /// without claims that deletes the entity before catch-up releases the
    /// claim; the index never activates with an entry no row holds.
    #[tokio::test]
    async fn an_inserted_claim_is_released_by_a_pre_claim_delete() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db =
                build_test_db("secondary-unique-build-claim-rollback-insert", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            put_source(&db, scope, kind, 0, &user_properties("seed@example.com")).await;
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
            let inserted = user_properties("inserted@example.com");
            mutate_source(&db, &driver, scope, kind, 1, &[], &inserted)
                .await
                .expect("the insert claims its value");
            legacy_building_write(
                &db,
                &driver,
                scope,
                &definition,
                index_id,
                generation,
                1,
                &inserted,
                &[],
            )
            .await;
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &BTreeMap::from([(0, user_properties("seed@example.com"))]),
            )
            .await;
            mutate_source(&db, &driver, scope, kind, 2, &[], &inserted)
                .await
                .expect("the deleted entity's value is free after activation");
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A pre-claim write to an entity validation already released leaves a
    /// delta whose before-image names the entry the generation still holds.
    /// A later claiming write releases that entry too, so recording its own
    /// value as the before-image never orphans it.
    #[tokio::test]
    async fn a_claiming_write_releases_the_entry_a_pre_claim_delta_recorded() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-build-claim-after-legacy", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let seed = user_properties("seed@example.com");
            put_source(&db, scope, kind, 0, &seed).await;
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            drive_until_stage(&db, &driver, operation_id, &mut claim_sequence, |stage| {
                matches!(stage, SecondaryBuildStage::Activate(_))
            })
            .await;
            assert!(
                !entity_lifecycle_rows(&db, scope, index_id, generation, kind, 0)
                    .await
                    .1,
                "validation released the entity"
            );
            let legacy = user_properties("legacy@example.com");
            legacy_building_write(
                &db,
                &driver,
                scope,
                &definition,
                index_id,
                generation,
                0,
                &seed,
                &legacy,
            )
            .await;
            let claimed = user_properties("claimed@example.com");
            mutate_source(&db, &driver, scope, kind, 0, &legacy, &claimed)
                .await
                .expect("the claiming write releases the recorded entry");
            assert_unique_claims(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &[(0, &claimed)],
            )
            .await;
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            mutate_source(&db, &driver, scope, kind, 1, &[], &seed)
                .await
                .expect("the released seed value is free");
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A scan reads its source outside its transaction. A claiming write that
    /// moves a scanned entity after that read but before the scan commits
    /// writes the entity's applied-state row, which the scan read through its
    /// transaction, so the scan cannot record the released value beside the
    /// new claim; it retries and indexes the moved value.
    #[tokio::test]
    async fn a_scan_racing_a_claiming_write_on_its_entity_retries() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-build-scan-race", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let before = user_properties("before@example.com");
            put_source(&db, scope, kind, 0, &before).await;
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("operation reads")
                .expect("operation exists");
            assert!(matches!(
                operation.progress(),
                IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(
                    SecondaryBuildStage::Scan(_)
                ))
            ));
            let transaction = db
                .begin(IsolationLevel::SerializableSnapshot)
                .expect("scan transaction begins");
            driver
                .step(
                    &db,
                    &transaction,
                    scope,
                    &operation,
                    DriverPreparation::Nothing,
                    SearchIndexBackfillLimits::default().batch(),
                )
                .await
                .expect("the scan stages the value it read");
            let after = user_properties("after@example.com");
            mutate_source(&db, &driver, scope, kind, 0, &before, &after)
                .await
                .expect("the claiming write commits first");
            assert!(
                transaction.commit().await.is_err(),
                "the scan conflicts on the entity's applied-state row"
            );
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &BTreeMap::from([(0, after)]),
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// A scan preparation that finds the cursor where the previous one left it
    /// made no progress, as when its batch lost its commit to a claiming
    /// write. After [`PREPARATIONS_BEFORE_FENCE`] such preparations the next
    /// one fences writers, and a batch that moves the cursor resets the count.
    #[tokio::test]
    async fn a_scan_that_keeps_losing_conflicts_fences_writers() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-scan-fallback", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            for entity_id in 0..4 {
                put_source(
                    &db,
                    scope,
                    kind,
                    entity_id,
                    &user_properties(&format!("seed-{entity_id}@example.com")),
                )
                .await;
            }
            let (operation_id, _, _) = create_build(&db, scope, &definition, 3).await;
            let gates = Arc::new(IndexScopeGates::default());
            let driver = SecondaryIndexDriver::new(Arc::clone(&gates));
            let mut claim_sequence = 1;
            let limits = one_entity_limits();
            let writer_waits = || async {
                tokio::time::timeout(Duration::from_millis(50), gates.mutation_permit(scope))
                    .await
                    .is_err()
            };
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("operation reads")
                .expect("operation exists");
            for attempt in 1..=PREPARATIONS_BEFORE_FENCE + 1 {
                let prepared = driver
                    .prepare_step(&db, scope, &operation, limits)
                    .await
                    .expect("the scan prepares");
                assert_eq!(
                    writer_waits().await,
                    attempt > PREPARATIONS_BEFORE_FENCE,
                    "attempt {attempt}"
                );
                drop(prepared);
            }
            assert_eq!(
                drive_one_with_limits(&db, &driver, operation_id, &mut claim_sequence, limits)
                    .await,
                CommittedOperationStep::Progressed
            );
            let operation = read_operation(&db, scope, operation_id)
                .await
                .expect("operation reads")
                .expect("operation exists");
            assert!(matches!(
                build_stage(&db, operation_id).await,
                SecondaryBuildStage::Scan(_)
            ));
            let prepared = driver
                .prepare_step(&db, scope, &operation, limits)
                .await
                .expect("the scan prepares");
            assert!(
                !writer_waits().await,
                "a batch that moved the cursor resets the count"
            );
            drop(prepared);
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Deleting an entity during a build releases its claim at once.
    #[tokio::test]
    async fn a_delete_during_a_build_releases_its_unique_claim() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-build-delete", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let taken = user_properties("taken@example.com");
            put_source(&db, scope, kind, 0, &taken).await;
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 0).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
            mutate_source(&db, &driver, scope, kind, 0, &taken, &[])
                .await
                .expect("delete releases the claim");
            mutate_source(&db, &driver, scope, kind, 1, &[], &taken)
                .await
                .expect("the released value is free");
            assert_eq!(
                drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            let sources = BTreeMap::from([(1, taken)]);
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Once the scan has indexed every row, a write during the build is
    /// rejected exactly when it would duplicate another entity's value, as
    /// on an Active index, through activation and after it. Inserts, moves
    /// and deletes over a small value pool collide often; the generation
    /// ends equal to the source.
    #[tokio::test]
    async fn unique_claims_during_a_build_match_a_uniqueness_model() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-build-model", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let pool = (0..5)
                .map(|value| user_properties(&format!("value-{value}@example.com")))
                .collect::<Vec<_>>();
            let mut sources = BTreeMap::new();
            for entity_id in 0..3_u64 {
                let properties = pool[usize::try_from(entity_id).expect("small id")].clone();
                put_source(&db, scope, kind, entity_id, &properties).await;
                sources.insert(entity_id, properties);
            }
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 2).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;

            let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
            let mut next = |bound: u64| {
                seed = seed
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                (seed >> 33) % bound
            };
            let mut activated = false;
            for step in 0..80 {
                let entity_id = next(6);
                let choice = next(6);
                let before = sources.get(&entity_id).cloned().unwrap_or_default();
                let after = match usize::try_from(choice).expect("small choice") {
                    5 => Vec::new(),
                    value => pool[value].clone(),
                };
                let holder = sources
                    .iter()
                    .find(|(other, properties)| **other != entity_id && **properties == after)
                    .map(|(other, _)| *other);
                let result =
                    mutate_source(&db, &driver, scope, kind, entity_id, &before, &after).await;
                match holder.filter(|_| !after.is_empty()) {
                    Some(existing) => {
                        assert!(
                            rejects_duplicate(&result, existing, entity_id),
                            "step {step}: {result:?}"
                        );
                    }
                    None => {
                        result.unwrap_or_else(|error| panic!("step {step}: {error:?}"));
                        if after.is_empty() {
                            sources.remove(&entity_id);
                        } else {
                            sources.insert(entity_id, after);
                        }
                    }
                }
                if !activated && step % 3 == 0 {
                    match drive_one(&db, &driver, operation_id, &mut claim_sequence).await {
                        CommittedOperationStep::Progressed => {}
                        CommittedOperationStep::Completed => activated = true,
                        other @ (CommittedOperationStep::TransientFailure
                        | CommittedOperationStep::Blocked) => {
                            panic!("step {step}: the build must not stall: {other:?}")
                        }
                    }
                }
            }
            if !activated {
                assert_eq!(
                    drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                    CommittedOperationStep::Completed
                );
            }
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// One entity's email before and after a change; `None` is no row.
    type EmailChange<'a> = (u64, Option<&'a str>, Option<&'a str>);

    /// [`mutate_rows_in_one_flush`] over `User` rows holding one email.
    async fn mutate_sources_in_one_flush(
        db: &Db,
        driver: &SecondaryIndexDriver,
        scope: DataScope,
        kind: IndexElementKind,
        changes: &[EmailChange<'_>],
    ) -> Result<()> {
        let rows = changes
            .iter()
            .map(|&(entity_id, before, after)| {
                (
                    entity_id,
                    before.map(user_properties).unwrap_or_default(),
                    after.map(user_properties).unwrap_or_default(),
                )
            })
            .collect::<Vec<_>>();
        mutate_rows_in_one_flush(db, driver, scope, kind, &rows).await
    }

    /// One entity's row before and after a change; an empty row is no row.
    type RowChange = (u64, Vec<Property>, Vec<Property>);

    /// Commits `changes` in order as one write whose secondary maintenance
    /// flushes once, at commit, as a request that reads no index between
    /// them does, and records its build deltas in `driver`'s ledgers. A
    /// change to an existing row edits one property at a time, as a
    /// request's SET items do.
    async fn mutate_rows_in_one_flush(
        db: &Db,
        driver: &SecondaryIndexDriver,
        scope: DataScope,
        kind: IndexElementKind,
        changes: &[RowChange],
    ) -> Result<()> {
        use crate::index_lifecycle::{graph_mutation, mutation_catalog};

        let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
        let mutations = load_mutation_set(&transaction, scope).await?;
        let routes = mutation_catalog::RoutedMutationTargets::Owned(
            mutations
                .targets
                .iter()
                .enumerate()
                .filter(|(_, target)| target.definition.element_kind() == kind)
                .map(|(ordinal, _)| mutation_catalog::MutationRouteTarget::Secondary(ordinal))
                .collect(),
        );
        let mut runtime = SecondaryMutationRuntime::default();
        for (entity_id, before, after) in changes {
            let entity = match kind {
                IndexElementKind::Node => graph_mutation::GraphEntity::node(*entity_id),
                IndexElementKind::Edge => graph_mutation::GraphEntity::edge(*entity_id),
            };
            let row = |properties: &[Property]| {
                graph_mutation::CanonicalPropertyRow::new(properties.to_vec())
            };
            let transitions = match (before.is_empty(), after.is_empty()) {
                (true, false) => vec![graph_mutation::GraphMutationTransition::create(
                    scope,
                    entity,
                    row(after),
                )],
                (false, true) => vec![graph_mutation::GraphMutationTransition::delete(
                    scope,
                    entity,
                    row(before),
                )],
                (false, false) => {
                    let edits = after
                        .iter()
                        .cloned()
                        .map(graph_mutation::PropertyEdit::set)
                        .chain(
                            before
                                .iter()
                                .filter(|old| after.iter().all(|new| new.name != old.name))
                                .map(|old| graph_mutation::PropertyEdit::remove(old.name.as_str())),
                        );
                    let mut current = row(before);
                    let mut transitions = Vec::new();
                    for edit in edits {
                        match graph_mutation::GraphMutationTransition::edit(
                            scope, entity, current, edit,
                        ) {
                            graph_mutation::PropertyEditOutcome::Unchanged(unchanged) => {
                                current = unchanged;
                            }
                            graph_mutation::PropertyEditOutcome::Changed(transition) => {
                                current = transition.after().expect("an edit leaves a row").clone();
                                transitions.push(transition);
                            }
                        }
                    }
                    assert!(!transitions.is_empty(), "a fixture change changes its row");
                    transitions
                }
                (true, true) => panic!("a fixture change has a row before or after it"),
            };
            for transition in &transitions {
                runtime.collect(scope, &mutations, &routes, transition)?;
            }
            crate::index_lifecycle::label_source::testing::stage_labels(
                &transaction,
                scope,
                kind,
                *entity_id,
                before,
                after,
            )
            .await;
            let key = source_key(scope, kind, *entity_id);
            if after.is_empty() {
                transaction.delete(key)?;
            } else {
                transaction.put(key, encode_properties(after))?;
            }
        }
        runtime.prepare(&transaction, &mutations).await?;
        let staged = runtime.consume_prepared()?;
        let committed = transaction.commit().await;
        driver.scope_gates.delta_ledgers().record(staged);
        committed?;
        Ok(())
    }

    /// What one flushed batch must do: commit, leaving each entity's email,
    /// or fail as a duplicate naming the key's owner and the entity that
    /// took it second.
    #[derive(Debug, Clone, Copy)]
    enum BatchOutcome {
        Commits(&'static [(u64, &'static str)]),
        Rejects { existing: u64, attempted: u64 },
    }

    /// Whether a batch runs while the unique index builds or once it is
    /// Active.
    #[derive(Debug, Clone, Copy)]
    enum UniqueIndexState {
        Building,
        Active,
    }

    /// A unique generation, building or Active, sees only a batch's final
    /// state. Releases and claims commit in whatever order the request wrote
    /// them, a value an entity passes through holds nothing, and only a key
    /// two entities hold once the batch ends fails, as a duplicate and never
    /// as corruption. Every seeded entity is scanned, so it holds its claim
    /// and an applied-state row but no delta, as a scan leaves it.
    #[tokio::test]
    async fn a_unique_batch_depends_only_on_its_final_state() {
        type Scenario = (
            &'static str,
            &'static [(u64, &'static str)],
            &'static [EmailChange<'static>],
            BatchOutcome,
        );
        let scenarios: [Scenario; 12] = [
            (
                "add, then drop the old owner",
                &[(0, "a")],
                &[(1, None, Some("a")), (0, Some("a"), None)],
                BatchOutcome::Commits(&[(1, "a")]),
            ),
            (
                "drop the old owner, then add",
                &[(0, "a")],
                &[(0, Some("a"), None), (1, None, Some("a"))],
                BatchOutcome::Commits(&[(1, "a")]),
            ),
            (
                "swap two keys",
                &[(0, "a"), (1, "b")],
                &[(0, Some("a"), Some("b")), (1, Some("b"), Some("a"))],
                BatchOutcome::Commits(&[(0, "b"), (1, "a")]),
            ),
            (
                "take a key its owner then moves off",
                &[(0, "a")],
                &[(1, None, Some("a")), (0, Some("a"), Some("b"))],
                BatchOutcome::Commits(&[(0, "b"), (1, "a")]),
            ),
            (
                "pass through a held key",
                &[(0, "a"), (1, "b")],
                &[(0, Some("a"), Some("b")), (0, Some("b"), Some("c"))],
                BatchOutcome::Commits(&[(0, "c"), (1, "b")]),
            ),
            (
                "leave a key and return to it",
                &[(0, "a"), (1, "b")],
                &[(0, Some("a"), Some("b")), (0, Some("b"), Some("a"))],
                BatchOutcome::Commits(&[(0, "a"), (1, "b")]),
            ),
            (
                "create and delete on a held key",
                &[(0, "a")],
                &[(1, None, Some("a")), (1, Some("a"), None)],
                BatchOutcome::Commits(&[(0, "a")]),
            ),
            (
                "delete one id and add it again elsewhere",
                &[(0, "a")],
                &[
                    (0, Some("a"), None),
                    (0, None, Some("b")),
                    (1, None, Some("a")),
                ],
                BatchOutcome::Commits(&[(0, "b"), (1, "a")]),
            ),
            (
                "two adds of one key",
                &[(0, "a")],
                &[(1, None, Some("c")), (2, None, Some("c"))],
                BatchOutcome::Rejects {
                    existing: 1,
                    attempted: 2,
                },
            ),
            (
                "an add of a held key",
                &[(0, "a")],
                &[(1, None, Some("a"))],
                BatchOutcome::Rejects {
                    existing: 0,
                    attempted: 1,
                },
            ),
            (
                "two adds of a released key",
                &[(0, "a")],
                &[
                    (0, Some("a"), None),
                    (1, None, Some("a")),
                    (2, None, Some("a")),
                ],
                BatchOutcome::Rejects {
                    existing: 1,
                    attempted: 2,
                },
            ),
            (
                "move onto a key its owner leaves and returns to",
                &[(0, "a"), (1, "b")],
                &[
                    (1, Some("b"), Some("c")),
                    (0, Some("a"), Some("b")),
                    (1, Some("c"), Some("b")),
                ],
                BatchOutcome::Rejects {
                    existing: 1,
                    attempted: 0,
                },
            ),
        ];
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            for state in [UniqueIndexState::Building, UniqueIndexState::Active] {
                for (name, seeds, changes, outcome) in scenarios {
                    let context = format!("{kind:?} {state:?}: {name}");
                    let definition = unique_definition(kind);
                    let db = build_test_db("secondary-unique-batch-final-state", &definition).await;
                    let scope = DataScope::LegacyUnscoped;
                    let mut sources = BTreeMap::new();
                    for &(entity_id, email) in seeds {
                        let properties = user_properties(email);
                        put_source(&db, scope, kind, entity_id, &properties).await;
                        sources.insert(entity_id, properties);
                    }
                    let upper = seeds.iter().map(|&(entity_id, _)| entity_id).max();
                    let (operation_id, index_id, generation) = create_build(
                        &db,
                        scope,
                        &definition,
                        upper.expect("every scenario seeds an owner"),
                    )
                    .await;
                    let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
                    let mut claim_sequence = 1;
                    match state {
                        UniqueIndexState::Building => {
                            drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence)
                                .await;
                        }
                        UniqueIndexState::Active => assert_eq!(
                            drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence)
                                .await,
                            CommittedOperationStep::Completed,
                            "{context}"
                        ),
                    }

                    let result =
                        mutate_sources_in_one_flush(&db, &driver, scope, kind, changes).await;
                    match outcome {
                        BatchOutcome::Commits(emails) => {
                            result.unwrap_or_else(|error| panic!("{context}: {error:?}"));
                            sources = emails
                                .iter()
                                .map(|&(entity_id, email)| (entity_id, user_properties(email)))
                                .collect();
                        }
                        BatchOutcome::Rejects {
                            existing,
                            attempted,
                        } => assert!(
                            rejects_duplicate(&result, existing, attempted),
                            "{context}: {result:?}"
                        ),
                    }
                    let holders = sources
                        .iter()
                        .map(|(entity_id, properties)| (*entity_id, properties.as_slice()))
                        .collect::<Vec<_>>();
                    assert_unique_claims(&db, scope, &definition, index_id, generation, &holders)
                        .await;
                    if matches!(state, UniqueIndexState::Building) {
                        assert_eq!(
                            drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence)
                                .await,
                            CommittedOperationStep::Completed,
                            "{context}"
                        );
                    }
                    assert_generation_equals_source(
                        &db,
                        scope,
                        &definition,
                        index_id,
                        generation,
                        &sources,
                    )
                    .await;
                    db.close().await.expect("secondary test database closes");
                }
            }
        }
    }

    /// Random batches of writes, made while a unique index builds and after
    /// it activates, commit exactly when their final state holds each key
    /// once, and the generation's claims then match the source.
    #[tokio::test]
    async fn unique_batches_match_a_final_state_model() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definition = unique_definition(kind);
            let db = build_test_db("secondary-unique-batch-model", &definition).await;
            let scope = DataScope::LegacyUnscoped;
            let pool = ["a", "b", "c", "d", "e", "f"];
            let mut emails = BTreeMap::<u64, &str>::new();
            for (entity_id, email) in [(0, "a"), (1, "b"), (2, "c")] {
                put_source(&db, scope, kind, entity_id, &user_properties(email)).await;
                emails.insert(entity_id, email);
            }
            let (operation_id, index_id, generation) =
                create_build(&db, scope, &definition, 2).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;

            let mut seed = 0xD1B5_4A32_D192_ED03_u64;
            let mut next = |bound: u64| {
                seed = seed
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                (seed >> 33) % bound
            };
            let (mut committed, mut rejected) = (0, 0);
            let mut activated = false;
            for step in 0..150 {
                let mut batch = emails.clone();
                let mut changes = Vec::new();
                for _ in 0..=next(4) {
                    let entity_id = next(5);
                    let before = batch.get(&entity_id).copied();
                    let after = pool
                        .get(usize::try_from(next(7)).expect("small choice"))
                        .copied();
                    if before == after {
                        continue;
                    }
                    match after {
                        Some(email) => batch.insert(entity_id, email),
                        None => batch.remove(&entity_id),
                    };
                    changes.push((entity_id, before, after));
                }
                let result = mutate_sources_in_one_flush(&db, &driver, scope, kind, &changes).await;
                let held = batch.values().collect::<BTreeSet<_>>();
                if held.len() < batch.len() {
                    assert!(
                        matches!(result, Err(HelixDbError::UniqueConstraintViolation { .. })),
                        "{kind:?} step {step}: {changes:?}: {result:?}"
                    );
                    rejected += 1;
                } else {
                    result.unwrap_or_else(|error| {
                        panic!("{kind:?} step {step}: {changes:?}: {error:?}")
                    });
                    emails = batch;
                    committed += 1;
                }
                let sources = emails
                    .iter()
                    .map(|(entity_id, email)| (*entity_id, user_properties(email)))
                    .collect::<Vec<_>>();
                let holders = sources
                    .iter()
                    .map(|(entity_id, properties)| (*entity_id, properties.as_slice()))
                    .collect::<Vec<_>>();
                assert_unique_claims(&db, scope, &definition, index_id, generation, &holders).await;
                if !activated && step % 4 == 0 {
                    match drive_one(&db, &driver, operation_id, &mut claim_sequence).await {
                        CommittedOperationStep::Progressed => {}
                        CommittedOperationStep::Completed => activated = true,
                        other @ (CommittedOperationStep::TransientFailure
                        | CommittedOperationStep::Blocked) => {
                            panic!("{kind:?} step {step}: the build must not stall: {other:?}")
                        }
                    }
                }
            }
            assert!(
                committed > 30 && rejected > 10,
                "{kind:?}: the model covers both outcomes: {committed} committed, {rejected} rejected"
            );
            if !activated {
                assert_eq!(
                    drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence).await,
                    CommittedOperationStep::Completed
                );
            }
            let sources = emails
                .iter()
                .map(|(entity_id, email)| (*entity_id, user_properties(email)))
                .collect();
            assert_generation_equals_source(
                &db,
                scope,
                &definition,
                index_id,
                generation,
                &sources,
            )
            .await;
            db.close().await.expect("secondary test database closes");
        }
    }

    /// One flush that changes two unique targets releases on both before it
    /// claims on either, and judges each by its own final state, whichever
    /// of them builds or is Active. An entity may take one entity's email
    /// and another's handle before they move off, two entities may swap
    /// both, a delete frees both its keys for two other entities, and a key
    /// released on one target frees nothing on the other.
    #[tokio::test]
    async fn a_unique_flush_judges_each_target_by_its_final_state() {
        /// An entity's email and handle; `None` is no row.
        type Values = Option<(&'static str, &'static str)>;
        /// One entity's values before and after a change.
        type Change = (u64, Values, Values);
        /// What the flush must do: commit, leaving each entity's email and
        /// handle, or fail as a duplicate of `property`.
        #[derive(Debug, Clone, Copy)]
        enum Outcome {
            Commits(&'static [(u64, &'static str, &'static str)]),
            Rejects {
                property: &'static str,
                existing: u64,
                attempted: u64,
            },
        }
        let row = |(email, handle): (&str, &str)| {
            vec![
                Property::string("$label", "User"),
                Property::string("email", email),
                Property::string("handle", handle),
            ]
        };
        let scenarios: [(&str, &[Change], Outcome); 4] = [
            (
                "take one entity's email and another's handle before both move off",
                &[
                    (2, None, Some(("a", "hb"))),
                    (0, Some(("a", "ha")), Some(("a2", "ha"))),
                    (1, Some(("b", "hb")), Some(("b", "hb2"))),
                ],
                Outcome::Commits(&[(0, "a2", "ha"), (1, "b", "hb2"), (2, "a", "hb")]),
            ),
            (
                "swap both values",
                &[
                    (0, Some(("a", "ha")), Some(("b", "hb"))),
                    (1, Some(("b", "hb")), Some(("a", "ha"))),
                ],
                Outcome::Commits(&[(0, "b", "hb"), (1, "a", "ha")]),
            ),
            (
                "a delete frees both keys for two entities",
                &[
                    (2, None, Some(("a", "h2"))),
                    (3, None, Some(("e3", "ha"))),
                    (0, Some(("a", "ha")), None),
                ],
                Outcome::Commits(&[(1, "b", "hb"), (2, "a", "h2"), (3, "e3", "ha")]),
            ),
            (
                "a key released on one target frees nothing on the other",
                &[
                    (0, Some(("a", "ha")), Some(("a2", "ha"))),
                    (2, None, Some(("a", "ha"))),
                ],
                Outcome::Rejects {
                    property: "handle",
                    existing: 0,
                    attempted: 2,
                },
            ),
        ];
        let states = [
            (UniqueIndexState::Building, UniqueIndexState::Building),
            (UniqueIndexState::Active, UniqueIndexState::Active),
            (UniqueIndexState::Building, UniqueIndexState::Active),
            (UniqueIndexState::Active, UniqueIndexState::Building),
        ];
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            let definitions = ["email", "handle"].map(|property| {
                validated(
                    match kind {
                        IndexElementKind::Node => {
                            SecondaryIndexDefinition::node_unique_equality("User", property)
                        }
                        IndexElementKind::Edge => {
                            SecondaryIndexDefinition::edge_unique_equality("User", property)
                        }
                    }
                    .expect("unique definition"),
                )
            });
            for (email_state, handle_state) in states {
                for (name, changes, outcome) in scenarios {
                    let context = format!("{kind:?} {email_state:?}/{handle_state:?}: {name}");
                    let db =
                        build_test_db("secondary-unique-two-target-flush", &definitions[0]).await;
                    let scope = DataScope::LegacyUnscoped;
                    let mut sources = BTreeMap::new();
                    for (entity_id, values) in [(0, ("a", "ha")), (1, ("b", "hb"))] {
                        let properties = row(values);
                        put_source(&db, scope, kind, entity_id, &properties).await;
                        sources.insert(entity_id, properties);
                    }
                    let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
                    let mut claim_sequence = 1;
                    let mut builds = Vec::new();
                    for definition in &definitions {
                        builds.push(create_build(&db, scope, definition, 1).await);
                    }
                    for ((operation_id, _, _), state) in
                        builds.iter().zip([email_state, handle_state])
                    {
                        match state {
                            UniqueIndexState::Building => {
                                drive_until_catch_up(
                                    &db,
                                    &driver,
                                    *operation_id,
                                    &mut claim_sequence,
                                )
                                .await;
                            }
                            UniqueIndexState::Active => assert_eq!(
                                drive_to_terminal(&db, &driver, *operation_id, &mut claim_sequence)
                                    .await,
                                CommittedOperationStep::Completed,
                                "{context}"
                            ),
                        }
                    }

                    let rows = changes
                        .iter()
                        .map(|&(entity_id, before, after)| {
                            (
                                entity_id,
                                before.map(row).unwrap_or_default(),
                                after.map(row).unwrap_or_default(),
                            )
                        })
                        .collect::<Vec<_>>();
                    let result = mutate_rows_in_one_flush(&db, &driver, scope, kind, &rows).await;
                    match outcome {
                        Outcome::Commits(values) => {
                            result.unwrap_or_else(|error| panic!("{context}: {error:?}"));
                            sources = values
                                .iter()
                                .map(|&(entity_id, email, handle)| {
                                    (entity_id, row((email, handle)))
                                })
                                .collect();
                        }
                        Outcome::Rejects {
                            property,
                            existing,
                            attempted,
                        } => assert!(
                            matches!(
                                &result,
                                Err(HelixDbError::UniqueConstraintViolation {
                                    property: violated,
                                    existing_id,
                                    attempted_id,
                                    ..
                                }) if violated == property
                                    && *existing_id == existing
                                    && *attempted_id == attempted
                            ),
                            "{context}: {result:?}"
                        ),
                    }
                    let holders = sources
                        .iter()
                        .map(|(entity_id, properties)| (*entity_id, properties.as_slice()))
                        .collect::<Vec<_>>();
                    for (definition, (operation_id, index_id, generation)) in
                        definitions.iter().zip(&builds)
                    {
                        assert_unique_claims(
                            &db,
                            scope,
                            definition,
                            *index_id,
                            *generation,
                            &holders,
                        )
                        .await;
                        if !matches!(
                            read_index(&db, scope, definition).await.state(),
                            IndexStateV2::Active { .. }
                        ) {
                            assert_eq!(
                                drive_to_terminal(&db, &driver, *operation_id, &mut claim_sequence)
                                    .await,
                                CommittedOperationStep::Completed,
                                "{context}"
                            );
                        }
                        assert_generation_equals_source(
                            &db,
                            scope,
                            definition,
                            *index_id,
                            *generation,
                            &sources,
                        )
                        .await;
                    }
                    db.close().await.expect("secondary test database closes");
                }
            }
        }
    }

    /// Releasing before claiming hides no real corruption. A building claim
    /// whose owner's row moved off it with no pending delta, and an Active
    /// entry naming another entity than the one releasing it, still fail as
    /// corruption, whatever else the batch releases.
    #[tokio::test]
    async fn a_unique_batch_still_reports_claims_no_change_accounts_for() {
        for kind in [IndexElementKind::Node, IndexElementKind::Edge] {
            for state in [UniqueIndexState::Building, UniqueIndexState::Active] {
                let definition = unique_definition(kind);
                let db = build_test_db("secondary-unique-batch-corruption", &definition).await;
                let scope = DataScope::LegacyUnscoped;
                put_source(&db, scope, kind, 0, &user_properties("a")).await;
                put_source(&db, scope, kind, 1, &user_properties("b")).await;
                let (operation_id, _, _) = create_build(&db, scope, &definition, 1).await;
                let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
                let mut claim_sequence = 1;
                let (changes, expected): (&[EmailChange<'_>], &str) = match state {
                    UniqueIndexState::Building => {
                        drive_until_catch_up(&db, &driver, operation_id, &mut claim_sequence).await;
                        // Entity 0's row leaves its claim behind the write path's back.
                        put_source(&db, scope, kind, 0, &user_properties("moved")).await;
                        (
                            &[(1, Some("b"), None), (2, None, Some("a"))],
                            "a unique secondary owner left its value without a pending delta",
                        )
                    }
                    UniqueIndexState::Active => {
                        assert_eq!(
                            drive_to_terminal(&db, &driver, operation_id, &mut claim_sequence)
                                .await,
                            CommittedOperationStep::Completed
                        );
                        // Entity 2's row takes entity 0's key behind the write path's back.
                        put_source(&db, scope, kind, 2, &user_properties("a")).await;
                        (
                            &[(1, Some("b"), None), (2, Some("a"), None)],
                            "active unique secondary row belongs to another entity",
                        )
                    }
                };
                let result = mutate_sources_in_one_flush(&db, &driver, scope, kind, changes).await;
                assert!(
                    matches!(
                        &result,
                        Err(HelixDbError::IndexCatalogCorruption(message)) if message == expected
                    ),
                    "{kind:?} {state:?}: {result:?}"
                );
                db.close().await.expect("secondary test database closes");
            }
        }
    }

    /// A flush coalesces an entity's changes only when each starts from the
    /// row the previous one left; anything else fails instead of losing a
    /// release.
    #[tokio::test]
    async fn a_unique_flush_rejects_changes_that_do_not_chain() {
        use crate::index_lifecycle::{graph_mutation, mutation_catalog};

        let db = test_db("secondary-unique-unchained-changes").await;
        let scope = DataScope::LegacyUnscoped;
        let ValidatedDynamicIndexDefinition::Secondary(definition) =
            unique_definition(IndexElementKind::Node)
        else {
            unreachable!("secondary fixture is type-checked")
        };
        let mutations = SecondaryMutationSet {
            targets: vec![SecondaryMutationTarget {
                index_id: IndexId::initial(),
                generation: IndexGenerationId::initial(),
                definition,
                mode: SecondaryMutationMode::MaintainActive,
            }],
        };
        let routes = mutation_catalog::RoutedMutationTargets::Owned(vec![
            mutation_catalog::MutationRouteTarget::Secondary(0),
        ]);
        let row = |email| graph_mutation::CanonicalPropertyRow::new(user_properties(email));
        let entity = graph_mutation::GraphEntity::node(1);
        let transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("transaction opens");
        let mut runtime = SecondaryMutationRuntime::default();
        for transition in [
            graph_mutation::GraphMutationTransition::create(scope, entity, row("a")),
            graph_mutation::GraphMutationTransition::delete(scope, entity, row("b")),
        ] {
            runtime
                .collect(scope, &mutations, &routes, &transition)
                .expect("each change collects");
        }
        assert!(matches!(
            runtime.flush(&transaction, &mutations).await,
            Err(HelixDbError::InvariantViolation(message))
                if message == "an entity's unique secondary changes do not chain"
        ));
        transaction.rollback();
        db.close().await.expect("secondary test database closes");
    }

    #[tokio::test]
    async fn abort_and_drop_publish_non_visible_state_before_exact_generation_cleanup() {
        let db = test_db("secondary-abort-drop-cleanup").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let source = user_properties("cleanup@example.com");
        put_source(&db, scope, IndexElementKind::Node, 0, &source).await;
        let (build_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        assert_eq!(
            drive_to_terminal(&db, &driver, build_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );

        let drop_receipt = drop_index_operation(&db, scope, &definition)
            .await
            .expect("active secondary drop is accepted");
        let IndexDdlReceipt::Accepted {
            operation_id: drop_id,
            ..
        } = drop_receipt
        else {
            panic!("active secondary drop must enqueue cleanup");
        };
        assert!(matches!(
            read_index(&db, scope, &definition).await.state(),
            IndexStateV2::Dropping { .. }
        ));
        assert!(!generation_rows(
            &db,
            scope,
            RecordKind::SecondaryEqualityBitmap,
            index_id,
            generation,
        )
        .await
        .is_empty());
        assert_eq!(
            drive_to_terminal(&db, &driver, drop_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        assert!(matches!(
            read_index(&db, scope, &definition).await.state(),
            IndexStateV2::Dropped { .. }
        ));
        assert!(generation_rows(
            &db,
            scope,
            RecordKind::SecondaryEqualityBitmap,
            index_id,
            generation,
        )
        .await
        .is_empty());
        // A store that does not admit dropped-generation entries gets none.
        assert_eq!(dropped::load_entries(&db).await.unwrap(), vec![]);

        let (build_id, _, next_generation) = create_build(&db, scope, &definition, 0).await;
        assert!(next_generation.get() > generation.get());
        assert_eq!(
            drive_one(&db, &driver, build_id, &mut claim_sequence).await,
            CommittedOperationStep::Progressed
        );
        let abort_receipt = drop_index_operation(&db, scope, &definition)
            .await
            .expect("building secondary drop begins abort");
        assert_eq!(
            abort_receipt,
            IndexDdlReceipt::ExistingOperation {
                operation_id: build_id,
            }
        );
        assert!(matches!(
            read_index(&db, scope, &definition).await.state(),
            IndexStateV2::Aborting { .. }
        ));
        assert_eq!(
            drive_to_terminal(&db, &driver, build_id, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        assert!(matches!(
            read_index(&db, scope, &definition).await.state(),
            IndexStateV2::Dropped { .. }
        ));
        for kind in [
            RecordKind::SecondaryEntry,
            RecordKind::SecondaryEqualityBitmap,
            RecordKind::BuildDelta,
            RecordKind::AppliedState,
        ] {
            assert!(generation_rows(&db, scope, kind, index_id, next_generation)
                .await
                .is_empty());
        }
        assert_eq!(dropped::load_entries(&db).await.unwrap(), vec![]);
        db.close().await.expect("secondary test database closes");
    }

    /// Proves a drop on a store that admits dropped-generation entries
    /// deletes no row and leaves its entry in the step that writes `Dropped`,
    /// that a drop admitted half-way through its rows finishes row by row,
    /// and that an aborted build leaves its rows and its entry the same way.
    #[tokio::test]
    async fn an_admitted_drop_leaves_its_rows_to_compactions_and_one_entry() {
        async fn owned_keys(
            db: &Db,
            scope: DataScope,
            index_id: IndexId,
            generation: IndexGenerationId,
        ) -> Vec<Bytes> {
            let mut keys = Vec::new();
            for kind in [
                RecordKind::SecondaryEntry,
                RecordKind::SecondaryEqualityBitmap,
                RecordKind::BuildDelta,
                RecordKind::AppliedState,
            ] {
                keys.extend(
                    generation_rows(db, scope, kind, index_id, generation)
                        .await
                        .into_iter()
                        .map(|(key, _)| key),
                );
            }
            keys
        }
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let one_row = batch_limits(1024, 1024 * 1024, 1, 16 * 1024 * 1024);
        for (name, half_way) in [
            ("secondary-admitted-drop", false),
            ("secondary-drop-admitted-half-way", true),
        ] {
            let db = test_db(name).await;
            if !half_way {
                dropped::admit_fixture(&db).await;
            }
            for entity_id in 0..4_u64 {
                put_source(
                    &db,
                    scope,
                    IndexElementKind::Node,
                    entity_id,
                    &user_properties(&format!("user{entity_id}@example.com")),
                )
                .await;
            }
            let (build_id, index_id, generation) = create_build(&db, scope, &definition, 3).await;
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let mut claim_sequence = 1;
            assert_eq!(
                drive_to_terminal(&db, &driver, build_id, &mut claim_sequence).await,
                CommittedOperationStep::Completed
            );
            let IndexDdlReceipt::Accepted {
                operation_id: drop_id,
                ..
            } = drop_index_operation(&db, scope, &definition)
                .await
                .expect("active secondary drop is accepted")
            else {
                panic!("active secondary drop must enqueue cleanup");
            };
            let keys = owned_keys(&db, scope, index_id, generation).await;
            assert!(
                keys.len() > 3,
                "row-by-row cleanup would take several steps"
            );

            if half_way {
                // A binary that knows no entries deleted one row and was
                // replaced. The admitted store hands what is left to the
                // entry: its next step deletes nothing more.
                assert_eq!(
                    drive_one_with_limits(&db, &driver, drop_id, &mut claim_sequence, one_row)
                        .await,
                    CommittedOperationStep::Progressed
                );
                let left = owned_keys(&db, scope, index_id, generation).await;
                assert_eq!(left.len(), keys.len() - 1);
                dropped::admit_fixture(&db).await;
                assert_eq!(
                    drive_one_with_limits(&db, &driver, drop_id, &mut claim_sequence, one_row)
                        .await,
                    CommittedOperationStep::Progressed
                );
                assert!(matches!(
                    read_operation(&db, scope, drop_id)
                        .await
                        .expect("drop operation is readable")
                        .expect("drop operation exists")
                        .progress(),
                    IndexOperationProgress::SecondaryCleanup(SecondaryCleanupProgress::Finalize(_))
                ));
                assert_eq!(owned_keys(&db, scope, index_id, generation).await, left);
                assert_eq!(dropped::load_entries(&db).await.unwrap(), vec![]);
                assert_eq!(
                    drive_one_with_limits(&db, &driver, drop_id, &mut claim_sequence, one_row)
                        .await,
                    CommittedOperationStep::Completed
                );
                assert_eq!(owned_keys(&db, scope, index_id, generation).await, left);
            } else {
                // Wherever an older image left a row-by-row cleanup, with a
                // row counted, a cursor held, or its entry lanes done, the
                // next step on an admitted store deletes nothing and keeps
                // the counters.
                let ValidatedDynamicIndexDefinition::Secondary(secondary) = &definition else {
                    panic!("the test definition is secondary");
                };
                let operation = read_operation(&db, scope, drop_id)
                    .await
                    .expect("drop operation is readable")
                    .expect("drop operation exists");
                let counted = OperationCounters {
                    entities: 1,
                    ..OperationCounters::default()
                };
                for begun in [
                    SecondaryCleanupProgress::DeleteEntries(PrefixScanProgress {
                        cursor: None,
                        counters: counted,
                    }),
                    SecondaryCleanupProgress::DeleteEntries(PrefixScanProgress {
                        cursor: Some(IndexCursor::try_new(keys[0].clone()).unwrap()),
                        counters: OperationCounters::default(),
                    }),
                    SecondaryCleanupProgress::DeleteDeltas(PrefixScanProgress {
                        cursor: None,
                        counters: counted,
                    }),
                ] {
                    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
                    let expected = match &begun {
                        SecondaryCleanupProgress::DeleteEntries(progress)
                        | SecondaryCleanupProgress::DeleteDeltas(progress) => progress.counters,
                        SecondaryCleanupProgress::Finalize(progress) => progress.counters,
                    };
                    let stepped = step_cleanup(
                        &transaction,
                        scope,
                        &operation,
                        secondary,
                        &begun,
                        false,
                        one_row,
                    )
                    .await
                    .unwrap();
                    assert!(
                        matches!(
                            &stepped,
                            IndexOperationStepResult::Progressed(
                                IndexOperationProgress::SecondaryCleanup(
                                    SecondaryCleanupProgress::Finalize(NoCursorProgress {
                                        counters
                                    })
                                )
                            ) if *counters == expected
                        ),
                        "{begun:?} {stepped:?}"
                    );
                    drop(transaction);
                    assert_eq!(owned_keys(&db, scope, index_id, generation).await, keys);
                }

                assert_eq!(
                    drive_one_with_limits(&db, &driver, drop_id, &mut claim_sequence, one_row)
                        .await,
                    CommittedOperationStep::Progressed
                );
                assert!(matches!(
                    read_operation(&db, scope, drop_id)
                        .await
                        .expect("drop operation is readable")
                        .expect("drop operation exists")
                        .progress(),
                    IndexOperationProgress::SecondaryCleanup(SecondaryCleanupProgress::Finalize(_))
                ));
                assert!(matches!(
                    read_index(&db, scope, &definition).await.state(),
                    IndexStateV2::Dropping { .. }
                ));
                assert_eq!(dropped::load_entries(&db).await.unwrap(), vec![]);
                assert_eq!(
                    drive_one_with_limits(&db, &driver, drop_id, &mut claim_sequence, one_row)
                        .await,
                    CommittedOperationStep::Completed
                );
                assert_eq!(owned_keys(&db, scope, index_id, generation).await, keys);
            }
            assert!(matches!(
                read_index(&db, scope, &definition).await.state(),
                IndexStateV2::Dropped { .. }
            ));
            // Either way the entry commits with the `Dropped` record, and
            // covers whatever rows the cleanup left.
            let entries = vec![(
                dropped::DroppedGeneration {
                    index_id,
                    generation,
                },
                DroppedGenerationValue {
                    scope,
                    rows: DroppedGenerationRows::Secondary,
                },
            )];
            assert_eq!(dropped::load_entries(&db).await.unwrap(), entries, "{name}");

            // Written on the admitted store in both cases: the fixture that
            // admits a store half way runs no label identity copy, so a
            // build there reads only the sources whose label rows were
            // written since.
            for entity_id in 4..8_u64 {
                put_source(
                    &db,
                    scope,
                    IndexElementKind::Node,
                    entity_id,
                    &user_properties(&format!("user{entity_id}@example.com")),
                )
                .await;
            }
            let (build_id, next_index_id, next_generation) =
                create_build(&db, scope, &definition, 7).await;
            assert_ne!(
                (next_index_id, next_generation),
                (index_id, generation),
                "{name}"
            );
            assert_eq!(
                drive_one(&db, &driver, build_id, &mut claim_sequence).await,
                CommittedOperationStep::Progressed
            );
            let built = owned_keys(&db, scope, next_index_id, next_generation).await;
            assert!(!built.is_empty(), "{name}");
            assert_eq!(
                drop_index_operation(&db, scope, &definition)
                    .await
                    .expect("building secondary drop begins abort"),
                IndexDdlReceipt::ExistingOperation {
                    operation_id: build_id,
                }
            );
            // The store admits entries by now in both cases: the abort deletes
            // no row and leaves its entry in the step that writes `Dropped`.
            assert_eq!(
                drive_one_with_limits(&db, &driver, build_id, &mut claim_sequence, one_row).await,
                CommittedOperationStep::Progressed
            );
            assert!(matches!(
                read_operation(&db, scope, build_id)
                    .await
                    .expect("aborting operation is readable")
                    .expect("aborting operation exists")
                    .progress(),
                IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Aborting(
                    SecondaryCleanupProgress::Finalize(_)
                ))
            ));
            assert!(matches!(
                read_index(&db, scope, &definition).await.state(),
                IndexStateV2::Aborting { .. }
            ));
            assert_eq!(dropped::load_entries(&db).await.unwrap(), entries, "{name}");
            assert_eq!(
                drive_one_with_limits(&db, &driver, build_id, &mut claim_sequence, one_row).await,
                CommittedOperationStep::Completed
            );
            assert!(matches!(
                read_index(&db, scope, &definition).await.state(),
                IndexStateV2::Dropped { .. }
            ));
            assert_eq!(
                owned_keys(&db, scope, next_index_id, next_generation).await,
                built
            );
            let entries = entries
                .into_iter()
                .chain([(
                    dropped::DroppedGeneration {
                        index_id: next_index_id,
                        generation: next_generation,
                    },
                    DroppedGenerationValue {
                        scope,
                        rows: DroppedGenerationRows::Secondary,
                    },
                )])
                .collect::<Vec<_>>();
            assert_eq!(dropped::load_entries(&db).await.unwrap(), entries, "{name}");
            db.close().await.expect("secondary test database closes");
        }
    }

    /// Proves an abort that deleted a row before the store admitted
    /// dropped-generation entries deletes nothing more once it does: its
    /// next step goes to the last one, which leaves the rows that remain to
    /// compactions and its entry in the commit that writes `Dropped`.
    #[tokio::test]
    async fn an_abort_admitted_half_way_is_handed_to_its_entry() {
        let db = test_db("secondary-abort-admitted-half-way").await;
        let scope = DataScope::LegacyUnscoped;
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let one_row = batch_limits(1024, 1024 * 1024, 1, 16 * 1024 * 1024);
        for entity_id in 0..4_u64 {
            put_source(
                &db,
                scope,
                IndexElementKind::Node,
                entity_id,
                &user_properties(&format!("user{entity_id}@example.com")),
            )
            .await;
        }
        let (build_id, index_id, generation) = create_build(&db, scope, &definition, 3).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        assert_eq!(
            drive_one(&db, &driver, build_id, &mut claim_sequence).await,
            CommittedOperationStep::Progressed
        );
        let owned = || async {
            let mut keys = 0;
            for kind in [
                RecordKind::SecondaryEntry,
                RecordKind::SecondaryEqualityBitmap,
                RecordKind::BuildDelta,
                RecordKind::AppliedState,
            ] {
                keys += generation_rows(&db, scope, kind, index_id, generation)
                    .await
                    .len();
            }
            keys
        };
        let built = owned().await;
        assert!(built > 2, "row-by-row cleanup would take several steps");
        drop_index_operation(&db, scope, &definition)
            .await
            .expect("building secondary drop begins abort");
        assert_eq!(
            drive_one_with_limits(&db, &driver, build_id, &mut claim_sequence, one_row).await,
            CommittedOperationStep::Progressed
        );
        assert_eq!(owned().await, built - 1);
        dropped::admit_fixture(&db).await;
        assert_eq!(
            drive_one_with_limits(&db, &driver, build_id, &mut claim_sequence, one_row).await,
            CommittedOperationStep::Progressed
        );
        assert_eq!(
            owned().await,
            built - 1,
            "the admitted store's first step deletes nothing"
        );
        assert_eq!(dropped::load_entries(&db).await.unwrap(), vec![]);
        assert_eq!(
            drive_one_with_limits(&db, &driver, build_id, &mut claim_sequence, one_row).await,
            CommittedOperationStep::Completed
        );
        assert_eq!(owned().await, built - 1);
        assert!(matches!(
            read_index(&db, scope, &definition).await.state(),
            IndexStateV2::Dropped { .. }
        ));
        assert_eq!(
            dropped::load_entries(&db).await.unwrap(),
            vec![(
                dropped::DroppedGeneration {
                    index_id,
                    generation,
                },
                DroppedGenerationValue {
                    scope,
                    rows: DroppedGenerationRows::Secondary,
                },
            )]
        );
        db.close().await.expect("secondary test database closes");
    }

    #[tokio::test]
    async fn tenant_move_keeps_generation_rows_in_their_exact_scopes() {
        let db = test_db("secondary-tenant-move").await;
        let tenant_a = DataScope::Tenant(crate::encoding::v2::keys::scope::TenantId::from_u128(1));
        let tenant_b = DataScope::Tenant(crate::encoding::v2::keys::scope::TenantId::from_u128(2));
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        let source_a = user_properties("a@example.com");
        let source_b = user_properties("b@example.com");
        put_source(&db, tenant_a, IndexElementKind::Node, 0, &source_a).await;
        put_source(&db, tenant_b, IndexElementKind::Node, 0, &source_b).await;
        let (operation_a, index_a, generation_a) =
            create_build(&db, tenant_a, &definition, 0).await;
        let (operation_b, index_b, generation_b) =
            create_build(&db, tenant_b, &definition, 0).await;
        let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
        let mut claim_sequence = 1;
        assert_eq!(
            drive_to_terminal(&db, &driver, operation_a, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );
        assert_eq!(
            drive_to_terminal(&db, &driver, operation_b, &mut claim_sequence).await,
            CommittedOperationStep::Completed
        );

        let transaction = db
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("tenant move transaction begins");
        let mutations_a = load_mutation_set(&transaction, tenant_a)
            .await
            .expect("tenant A mutation set loads");
        let mutations_b = load_mutation_set(&transaction, tenant_b)
            .await
            .expect("tenant B mutation set loads");
        // Both generations are Active, so neither write records a delta.
        for staged in [
            maintain_entity(
                &transaction,
                tenant_a,
                &mutations_a,
                IndexElementKind::Node,
                0,
                &source_a,
                &[],
            )
            .await
            .expect("tenant A removal is staged"),
            maintain_entity(
                &transaction,
                tenant_b,
                &mutations_b,
                IndexElementKind::Node,
                1,
                &[],
                &source_a,
            )
            .await
            .expect("tenant B insertion is staged"),
        ] {
            assert!(staged.is_empty());
        }
        transaction
            .delete(source_key(tenant_a, IndexElementKind::Node, 0))
            .expect("tenant A source delete is staged");
        transaction
            .put(
                source_key(tenant_b, IndexElementKind::Node, 1),
                encode_properties(&source_a),
            )
            .expect("tenant B source put is staged");
        transaction.commit().await.expect("tenant move commits");

        assert!(generation_rows(
            &db,
            tenant_a,
            RecordKind::SecondaryEqualityBitmap,
            index_a,
            generation_a,
        )
        .await
        .is_empty());
        assert_eq!(
            generation_rows(
                &db,
                tenant_b,
                RecordKind::SecondaryEqualityBitmap,
                index_b,
                generation_b,
            )
            .await
            .len(),
            2
        );
        db.close().await.expect("secondary test database closes");
    }

    #[tokio::test]
    async fn every_tenant_build_and_drop_stage_resumes_after_database_reopen() {
        let store = Arc::new(InMemory::new());
        let path = "secondary-reopen-every-stage";
        let mut db = Db::builder(path, store.clone())
            .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
            .build()
            .await
            .expect("reopen test database opens");
        bootstrap_writer(&db)
            .await
            .expect("reopen test database bootstraps");
        let scope = DataScope::Tenant(crate::encoding::v2::keys::scope::TenantId::from_u128(
            0xABCD,
        ));
        let definition = validated(
            SecondaryIndexDefinition::node_equality("User", "email")
                .expect("node equality definition"),
        );
        put_source(
            &db,
            scope,
            IndexElementKind::Node,
            0,
            &user_properties("resume@example.com"),
        )
        .await;
        let (build_id, _, _) = create_build(&db, scope, &definition, 0).await;
        let mut claim_sequence = 1;
        let mut build_stages = BTreeSet::new();
        loop {
            let operation = read_operation(&db, scope, build_id)
                .await
                .expect("build operation is readable")
                .expect("build operation exists");
            let IndexOperationProgress::SecondaryBuild(SecondaryBuildProgress::Constructing(stage)) =
                operation.progress()
            else {
                panic!("build operation retains constructing progress");
            };
            build_stages.insert(match stage {
                SecondaryBuildStage::Scan(_) => "scan",
                SecondaryBuildStage::CatchUp(_) => "catch_up",
                SecondaryBuildStage::Validate(_) => "validate",
                SecondaryBuildStage::Activate(_) => "activate",
            });
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let step = drive_one(&db, &driver, build_id, &mut claim_sequence).await;
            if step == CommittedOperationStep::Completed {
                break;
            }
            assert_eq!(step, CommittedOperationStep::Progressed);
            db.close().await.expect("checkpoint flushes before reopen");
            db = Db::builder(path, store.clone())
                .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
                .build()
                .await
                .expect("database reopens after build checkpoint");
        }
        assert_eq!(
            build_stages,
            BTreeSet::from(["activate", "catch_up", "scan", "validate"])
        );

        let drop_receipt = drop_index_operation(&db, scope, &definition)
            .await
            .expect("reopen test drop is accepted");
        let IndexDdlReceipt::Accepted {
            operation_id: drop_id,
            ..
        } = drop_receipt
        else {
            panic!("active index drop enqueues cleanup");
        };
        let mut cleanup_stages = BTreeSet::new();
        loop {
            let operation = read_operation(&db, scope, drop_id)
                .await
                .expect("drop operation is readable")
                .expect("drop operation exists");
            assert_eq!(operation.kind(), IndexOperationKind::Drop);
            let IndexOperationProgress::SecondaryCleanup(stage) = operation.progress() else {
                panic!("drop operation retains secondary cleanup progress");
            };
            cleanup_stages.insert(match stage {
                SecondaryCleanupProgress::DeleteEntries(_) => "delete_entries",
                SecondaryCleanupProgress::DeleteDeltas(_) => "delete_deltas",
                SecondaryCleanupProgress::Finalize(_) => "finalize",
            });
            let driver = SecondaryIndexDriver::new(Arc::new(IndexScopeGates::default()));
            let step = drive_one(&db, &driver, drop_id, &mut claim_sequence).await;
            if step == CommittedOperationStep::Completed {
                break;
            }
            assert_eq!(step, CommittedOperationStep::Progressed);
            db.close()
                .await
                .expect("cleanup checkpoint flushes before reopen");
            db = Db::builder(path, store.clone())
                .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
                .build()
                .await
                .expect("database reopens after cleanup checkpoint");
        }
        assert_eq!(
            cleanup_stages,
            BTreeSet::from(["delete_deltas", "delete_entries", "finalize"])
        );
        db.close().await.expect("reopen test database closes");
    }

    /// Authoritative verification reads only the label and indexed property,
    /// with any-label and first-property semantics over duplicate names, and
    /// fails on a corrupt row exactly when it reads one.
    #[tokio::test]
    async fn authoritative_verification_reads_label_and_property_like_the_full_decoder() {
        let db = test_db("secondary-authoritative-verification-golden").await;
        let scope = DataScope::LegacyUnscoped;
        let key = |id: u64| {
            authoritative_property_key(
                scope,
                IndexEntity {
                    kind: IndexElementKind::Node,
                    id: IndexEntityId::new(id),
                },
            )
        };
        let a = PropertyValue::String("a".into());
        let rows = [
            vec![
                Property::string("$label", "User"),
                Property::string("email", "a"),
            ],
            vec![
                Property::string("$label", "Other"),
                Property::string("$label", "User"),
                Property::string("email", "a"),
            ],
            vec![
                Property::string("$label", "User"),
                Property::string("email", "b"),
                Property::string("email", "a"),
            ],
            vec![Property::string("$label", "User")],
            vec![Property::string("email", "a")],
            Vec::new(),
            vec![
                Property::string("$label", "User"),
                Property::i64("email", 5),
            ],
            vec![
                Property::f32_array("embedding", vec![0.25; 1536]),
                Property::string("email", "a"),
                Property::bytes("blob", vec![9; 10_000]),
                Property::string("$label", "User"),
            ],
        ];
        for (id, properties) in (1_u64..).zip(&rows) {
            db.put(key(id), encode_properties(properties))
                .await
                .unwrap();
        }
        db.put(key(9), Bytes::from_static(b"corrupt authority"))
            .await
            .unwrap();
        let label = UnindexedLabel {
            scope,
            kind: IndexElementKind::Node,
            label: "User",
            property: "email",
        };
        let deadline = || Ok(());
        let verified = |accept: fn(Option<&PropertyValue>) -> bool, ids: Vec<u64>| {
            verified_unindexed_rows(
                &db,
                UnindexedLabel { ..label },
                roaring::RoaringTreemap::from_iter(ids),
                accept,
                &deadline,
                None,
            )
        };
        let rows_of =
            |bitmap: crate::query_resources::bitmap::Bitmap| bitmap.iter().collect::<Vec<_>>();
        assert_eq!(
            rows_of(
                verified(
                    |value| value == Some(&PropertyValue::String("a".into())),
                    (1..=8).chain([10]).collect()
                )
                .await
                .unwrap()
            ),
            vec![1, 2, 8]
        );
        assert_eq!(
            rows_of(
                verified(|value| value.is_none(), (1..=8).collect())
                    .await
                    .unwrap()
            ),
            vec![4]
        );
        assert!(matches!(
            verified(|_| true, (1..=9).collect()).await,
            Err(HelixDbError::Encoding(_))
        ));

        let ValidatedDynamicIndexDefinition::Secondary(equality) =
            validated(SecondaryIndexDefinition::node_equality("User", "email").unwrap())
        else {
            unreachable!("equality definition is secondary");
        };
        let ValidatedDynamicIndexDefinition::Secondary(range) =
            validated(SecondaryIndexDefinition::node_range("User", "email").unwrap())
        else {
            unreachable!("range definition is secondary");
        };
        let RangeValueProjection::Indexed(range_a) =
            project_range_value(&a, StorageRangeIndexDirection::Asc)
        else {
            unreachable!("strings are range indexed");
        };
        let mut equal = Vec::new();
        let mut in_range = Vec::new();
        for id in (1..=8).chain([10]) {
            let entity = IndexEntityId::new(id);
            if authoritative_equality_matches(&db, scope, &equality, entity, &a, None)
                .await
                .unwrap()
            {
                equal.push(id);
            }
            if authoritative_range_matches(
                &range,
                db.get(key(id)).await.unwrap().as_ref(),
                StorageRangeIndexDirection::Asc,
                &range_a,
                None,
                &[],
                &exact::UnobservedRangeScan,
            )
            .unwrap()
                == RecordCheck::Admitted
            {
                in_range.push(id);
            }
        }
        assert_eq!(equal, vec![1, 2, 8]);
        assert_eq!(in_range, vec![1, 2, 8]);
        let corrupt = IndexEntityId::new(9);
        assert!(matches!(
            authoritative_equality_matches(&db, scope, &equality, corrupt, &a, None).await,
            Err(HelixDbError::Encoding(_))
        ));
        assert!(matches!(
            authoritative_range_matches(
                &range,
                db.get(key(9)).await.unwrap().as_ref(),
                StorageRangeIndexDirection::Asc,
                &range_a,
                None,
                &[],
                &exact::UnobservedRangeScan,
            ),
            Err(HelixDbError::Encoding(_))
        ));
        let entity = |id: u64| IndexEntity {
            kind: IndexElementKind::Node,
            id: IndexEntityId::new(id),
        };
        for id in 1..=8 {
            let stored = db.get(key(id)).await.unwrap().unwrap();
            let decoded = decode_properties(&stored).unwrap();
            let read = read_authoritative_properties(&db, scope, &equality, entity(id))
                .await
                .unwrap()
                .unwrap();
            for definition in [&equality, &range] {
                assert_eq!(
                    format!(
                        "{:?}",
                        canonical_value(definition, &read, IndexEntityId::new(id))
                    ),
                    format!(
                        "{:?}",
                        canonical_value(definition, &decoded, IndexEntityId::new(id))
                    ),
                    "{id}"
                );
            }
        }
        assert!(
            read_authoritative_properties(&db, scope, &equality, entity(10))
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            read_authoritative_properties(&db, scope, &equality, entity(9)).await,
            Err(HelixDbError::Encoding(_))
        ));
        db.close().await.unwrap();
    }
}

#[cfg(test)]
#[path = "../../tests/unit/index_lifecycle_secondary_contracts.rs"]
mod external_contracts;

#[cfg(test)]
pub(crate) use exact::RangeScanCounters;

#[cfg(test)]
mod ordered_tests;

#[cfg(test)]
mod race_tests;

#[cfg(test)]
mod test_read_counters;

#[cfg(test)]
#[path = "../../tests/unit/secondary_unique_batch.rs"]
mod unique_batch_contracts;
