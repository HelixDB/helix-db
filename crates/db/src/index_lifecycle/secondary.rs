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
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::ManagedIndexKey as IndexKey;
use crate::encoding::v2::keys::{
    CanonicalSecondaryValue, IndexEntity, IndexEntityStateKey, RecordKind, ScopedKey,
    SecondaryEntryKey, SecondaryEntryLane, SecondaryEqualityBitmapKey, STORAGE_KEY_MAX_LEN,
};
use crate::encoding::v2::keys::{
    DataKey, DataKeyKind, EdgePropertyByIdKey, KeyPrefix, NodePropertyKey,
};
use crate::encoding::v2::values::property::equality_index_value::{
    project_equality_value, EqualityValueProjection,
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
    CleanupEnd, CommittedOperationStep, CommittedStepState, IndexOperationDriver,
    IndexOperationStepExecution, IndexOperationStepPermit, IndexOperationStepResult,
    PreparedIndexOperationStep,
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
    record_equality_graph_read, scan_active_range_generation_ordered, ExactRangeScanProgress,
    OrderedRangeCursor,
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
            let old_value = match canonical_value(&target.definition, before) {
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
        let old_value = match canonical_value(&target.definition, before) {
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
                        canonical_value(&target.definition, &properties)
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
struct ObservedValidationBatch {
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
                    let authoritative = canonical_value(definition, &properties)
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
                    .and_then(|properties| canonical_value(definition, &properties).ok().flatten())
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
fn storable_value(
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    definition: &ValidatedSecondaryIndexDefinition,
    properties: &[Property],
    entity_id: IndexEntityId,
) -> std::result::Result<Option<CanonicalSecondaryValue>, SecondaryValueError> {
    let Some(value) = canonical_value(definition, properties)? else {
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
const DIRECT_UNINDEXED_VERIFICATION_ROWS: u64 = 4 * helix_planner::cost::RECORD_BATCH_ROWS;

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
        equality_lane_rows(reader, handle, compatibility, deadline).await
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

/// Every entity one Active equality generation holds, from one scan of its
/// lane (two for a reader that still unions deployed V3 entries), checking
/// `deadline` before every row.
async fn equality_lane_rows(
    reader: &(impl DbReadOps + Sync),
    handle: &ActiveIndexHandle,
    compatibility: ReaderStorageCompatibility,
    deadline: &(impl Fn() -> Result<()> + Sync),
) -> Result<roaring::RoaringTreemap> {
    let Some(
        definition @ (ValidatedSecondaryIndexDefinition::NodeEquality { .. }
        | ValidatedSecondaryIndexDefinition::EdgeEquality { .. }),
    ) = handle.secondary_definition()
    else {
        return Err(corruption(
            "unindexed label rows require an Active equality definition",
        ));
    };
    let scope = handle.scope();
    let mut held = roaring::RoaringTreemap::new();
    if definition_uses_equality_bitmap(definition) {
        #[cfg(any(test, feature = "bench-internals"))]
        record(ReadKind::Scan);
        let prefix = IndexKey::data_prefix(
            scope,
            ScopedKey::secondary_equality_bitmap_prefix(
                handle.index_id(),
                handle.generation(),
                definition.element_kind(),
            ),
        );
        let mut rows = reader.scan_prefix(&prefix, ..).await?;
        loop {
            deadline()?;
            let Some(row) = rows.next().await? else {
                break;
            };
            let IndexKey::Data {
                kind: ScopedKey::SecondaryEqualityBitmap(key),
                ..
            } = IndexKey::parse_from_slice(scope, &row.key)?
            else {
                return Err(corruption(
                    "equality bitmap lane prefix yielded another key kind",
                ));
            };
            if key.index_id != handle.index_id() || key.generation != handle.generation() {
                return Err(corruption(
                    "equality bitmap lane prefix yielded another generation",
                ));
            }
            held |= SecondaryEqualityBitmapValue::decode(&row.value)?.into_ids();
        }
        if compatibility != ReaderStorageCompatibility::LegacyEqualityUnion {
            return Ok(held);
        }
    }
    // Unique owners, and the deployed V3 per-entity entries a legacy reader
    // still unions, are one entry per entity in the definition's lane.
    #[cfg(any(test, feature = "bench-internals"))]
    record(ReadKind::Scan);
    let lane = definition_lane(definition);
    let prefix = IndexKey::data_prefix(
        scope,
        ScopedKey::secondary_lane_prefix(handle.index_id(), handle.generation(), lane),
    );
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
                "equality entry lane prefix yielded another key kind",
            ));
        };
        let owner =
            decode_secondary_entry_value(handle.index_id(), handle.generation(), lane, &row.value)?;
        if entry
            .entity_id()
            .is_some_and(|key_owner| key_owner != owner)
        {
            return Err(corruption("equality entry key and value owners disagree"));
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
/// what they read must change this selection with it.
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

#[allow(clippy::too_many_arguments)]
async fn authoritative_range_matches(
    reader: &(impl DbReadOps + Sync),
    scope: DataScope,
    definition: &ValidatedSecondaryIndexDefinition,
    entity_id: IndexEntityId,
    direction: StorageRangeIndexDirection,
    key_value: &CanonicalRangeValue,
    query: Option<&SecondaryRangeQuery>,
    progress: &dyn ExactRangeScanProgress,
) -> Result<bool> {
    let entity = IndexEntity {
        kind: definition.element_kind(),
        id: entity_id,
    };
    progress.checkpoint()?;
    progress.authoritative_read();
    let Some(bytes) = reader
        .get(authoritative_property_key(scope, entity))
        .await?
    else {
        return Ok(false);
    };
    progress.authoritative_decode();
    let properties = decode_indexed_source(definition, &bytes, &mut view::Scratch::new())?;
    if !properties_match_definition(definition, &properties) {
        return Ok(false);
    }
    let Some(property) = properties
        .iter()
        .find(|property| property.name == definition.property().as_str())
    else {
        return Ok(false);
    };
    let RangeValueProjection::Indexed(authoritative) =
        project_range_value(&property.value, direction)
    else {
        return Ok(false);
    };
    if &authoritative != key_value {
        return Ok(false);
    }
    Ok(query.is_none_or(|query| secondary_range_query_matches(query, &property.value)))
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
mod tests;

#[cfg(test)]
#[path = "../../tests/unit/index_lifecycle_secondary_contracts.rs"]
mod external_contracts;

#[cfg(test)]
pub(crate) use exact::RangeScanCounters;

#[cfg(test)]
mod ordered_tests;

#[cfg(test)]
#[path = "../../tests/unit/secondary_unique_batch.rs"]
mod unique_batch_contracts;
