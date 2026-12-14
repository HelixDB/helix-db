//! Queued vector publication through the build planner.
//!
//! The publication worker collapses each selected entity's ordered operation
//! prefix into one physical effect: remove the entity from every other
//! partition any selected operation's `previous` routing names, then upsert
//! the last operation's replacement. Effects are planned in order exactly as a
//! build plans source entities ([`super::driver::plan_and_apply`]): in one
//! disposable snapshot transaction through one session checked out of the
//! planning budget builds share ([`super::driver::VectorBuildCache`]), at
//! deterministic layers, each admitted against the publication budget beside
//! the acknowledgement. The first effect that does not fit ends the batch, and
//! the captured writes of the admitted prefix are applied to the serializable
//! publication transaction. No source graph row is read. Like a build's
//! session between steps, the session outlives an attempt only once that
//! attempt commits, and the next attempt on the target reuses it only at
//! exactly that commit ([`VectorPublicationCheckpoint`]).
//!
//! A generation's physical state for an entity is always one state of its
//! queued chain: the state before the first outstanding operation, or, after
//! an initial build scanned the entity while earlier operations were still
//! queued, a later intermediate state. Consecutive operations are continuous
//! (each `previous` is the prior replacement's partition), so the union of
//! `previous` partitions covers every state the entity can physically occupy.
//! Removal tolerates an absent entity or partition, and HNSW deletion of an
//! absent node stages no semantic change. An upsert of the exact vector the
//! entity already holds at its deterministic layer stages nothing, so a replay
//! of a state the build indexed costs only its reads.
//!
//! # Sole writer
//!
//! Planning reads HNSW rows from a snapshot outside the publication
//! transaction, or from a session retained since the target's last commit, so
//! those reads register no serializable conflicts. That is sound because the
//! publisher is the only writer of an Active generation's physical rows:
//! [`VectorPublicationCheckpoint`] goes through every other writer. Tenant
//! mappings and the physical-ID watermark are still read through the
//! publication transaction, and a physical ID another index allocates before
//! the snapshot opens is a retryable conflict.

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

use slatedb::{Db, DbTransaction, IsolationLevel};

use crate::config::SearchIndexBatchLimits;
use crate::encoding::v2::values::indexes::operation_queue::QueuedVectorReplacement;
use crate::error::{HelixDbError, Result};
use crate::search::vector::{
    self, Distance, VectorCacheWriteSet, VectorDistanceMetric, VectorIndex, VectorWriteRecorder,
};

use super::super::queue::publication::VectorPublicationResources;
use super::super::queue::storage::AcknowledgementOutput;
use super::super::queue::QueueTarget;
use super::super::{IndexGenerationPublicationPermit, VectorPhysicalLayout};
use super::driver::{
    deterministic_layer, plan_and_apply, CheckedOutSession, EntityPlanOutcome, OfferedVectorBuild,
    VectorBatchAccounting, VectorPlanTarget, VectorPublicationCheckpoint,
};
use super::{
    corruption, ActiveIndexHandle, IndexEntityId, TextPartition, ValidatedVectorIndexDefinition,
    VectorIndexedDocument,
};

/// One entity's collapsed queued effect.
#[derive(Debug, Clone)]
pub(crate) struct QueuedVectorEffect {
    pub(crate) entity_id: IndexEntityId,
    /// Distinct partitions the entity may occupy before this effect, in
    /// chain order; every one other than the replacement's is cleared.
    pub(crate) stale: Vec<TextPartition>,
    /// Final state after the last selected operation; `None` deletes.
    pub(crate) replacement: Option<QueuedVectorReplacement>,
}

/// How many effects one publication staged.
pub(crate) enum StagedEffects {
    /// The first `staged` effects fit the budget and were staged; no later
    /// one was.
    Prefix {
        staged: NonZeroUsize,
        /// The attempt's clean planning session, to retain once the commit it
        /// was offered at succeeds.
        retained: Option<Box<OfferedVectorBuild>>,
    },
    /// Not even the first effect fits beside the reserved output; nothing was
    /// staged.
    NoneFits,
    /// Planning the effect at `position` failed with `error`, so the caller
    /// can tell which entity failed. Every earlier effect is staged and the
    /// failed one may be partly planned, so the transaction must not commit.
    Failed {
        position: usize,
        error: HelixDbError,
    },
}

/// Plans `effects` in order and stages the longest prefix that fits `limits`
/// beside `reserved`, the output already staged for the acknowledgement.
///
/// Every admitted write to a resident-cache row is recorded in `cache_writes`,
/// and every tenant partition an admitted removal empties is reclaimed and
/// recorded there for retirement.
///
/// Planning reuses the session retained after the target's commit numbered
/// `latest_commit` when that is still the retained one, and offers its own
/// session for retention at `commit`, the number this attempt's commit takes.
///
/// An error planning one effect is [`StagedEffects::Failed`]; an error before
/// any effect is planned is returned.
#[allow(
    clippy::too_many_arguments,
    reason = "publication binds the exact storage, generation, budget, planner resources, cache effects, and session checkpoints"
)]
pub(crate) async fn stage_active_effects(
    db: &Db,
    transaction: &DbTransaction,
    permit: &IndexGenerationPublicationPermit,
    handle: &ActiveIndexHandle,
    effects: &[QueuedVectorEffect],
    limits: SearchIndexBatchLimits,
    reserved: AcknowledgementOutput,
    resources: &VectorPublicationResources,
    cache_writes: &VectorCacheWriteSet,
    latest_commit: Option<NonZeroU64>,
    commit: NonZeroU64,
) -> Result<StagedEffects> {
    let ActiveIndexHandle::Vector {
        scope,
        index_id,
        generation,
        record_revision,
        definition,
        ..
    } = handle
    else {
        return Err(corruption(
            "vector publication received another family handle",
        ));
    };
    assert_eq!(
        QueueTarget::new(*scope, *index_id, *generation),
        permit.target(),
        "publication plans only the generation it owns"
    );
    let checkpoint = |commit| VectorPublicationCheckpoint {
        target: permit.target(),
        index_record_revision: *record_revision,
        commit,
    };
    let reuse = latest_commit.map(checkpoint);
    let retain = checkpoint(commit);
    let target = VectorPlanTarget::publication(handle, cache_writes)?;
    match definition.metric() {
        VectorDistanceMetric::Cosine => {
            stage_with_distance::<vector::distance::Cosine>(
                db,
                transaction,
                &target,
                definition,
                effects,
                limits,
                reserved,
                resources,
                permit,
                reuse,
                retain,
            )
            .await
        }
        VectorDistanceMetric::Euclidean => {
            stage_with_distance::<vector::distance::Euclidean>(
                db,
                transaction,
                &target,
                definition,
                effects,
                limits,
                reserved,
                resources,
                permit,
                reuse,
                retain,
            )
            .await
        }
        VectorDistanceMetric::Manhattan => {
            stage_with_distance::<vector::distance::Manhattan>(
                db,
                transaction,
                &target,
                definition,
                effects,
                limits,
                reserved,
                resources,
                permit,
                reuse,
                retain,
            )
            .await
        }
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "publication binds the exact storage, target, budget, planner resources, and session checkpoints"
)]
async fn stage_with_distance<D: Distance + 'static>(
    db: &Db,
    transaction: &DbTransaction,
    target: &VectorPlanTarget<'_>,
    definition: &ValidatedVectorIndexDefinition,
    effects: &[QueuedVectorEffect],
    limits: SearchIndexBatchLimits,
    reserved: AcknowledgementOutput,
    resources: &VectorPublicationResources,
    permit: &IndexGenerationPublicationPermit,
    reuse: Option<VectorPublicationCheckpoint>,
    retain: VectorPublicationCheckpoint,
) -> Result<StagedEffects> {
    let planning = db.begin(IsolationLevel::Snapshot)?;
    let recorder = VectorWriteRecorder::new();
    let mut accounting =
        VectorBatchAccounting::reserving(limits, reserved.operations, reserved.bytes);
    let mut session = resources
        .planning_cache
        .checkout_publication::<D>(permit, reuse.as_ref(), limits.max_input_bytes())
        .await;
    let presearch =
        start_presearch::<D>(db, target, definition, effects, resources, &mut session).await;
    let mut staged = 0_usize;
    for (position, effect) in effects.iter().enumerate() {
        if let Some(presearch) = &presearch {
            session.offer_distance_memo(presearch.take(position).await);
        }
        let next = effect
            .replacement
            .as_ref()
            .map(|replacement| VectorIndexedDocument {
                partition: replacement.partition().clone(),
                vector: replacement.vector().to_vec(),
            });
        let planned = match plan_and_apply::<D>(
            &planning,
            &recorder,
            transaction,
            target,
            definition,
            Arc::clone(&resources.simhasher_registry),
            resources.batch_reads,
            effect.entity_id,
            &effect.stale,
            next.as_ref(),
            &accounting,
            &mut session,
        )
        .await
        {
            Ok(planned) => planned,
            Err(error) => return Ok(StagedEffects::Failed { position, error }),
        };
        let EntityPlanOutcome::Admitted {
            vector_writes,
            single_vector_output_bytes,
            lifecycle_operations,
            lifecycle_bytes,
            ..
        } = planned
        else {
            session.discard_entity();
            break;
        };
        // Selection already bounded the batch's input bytes.
        accounting.admit(
            0,
            vector_writes,
            single_vector_output_bytes,
            lifecycle_operations,
            lifecycle_bytes,
        )?;
        staged += 1;
    }
    if let Some(presearch) = presearch {
        presearch.finish(&mut session).await;
    }
    #[cfg(test)]
    {
        let stats = session.stats();
        resources.planning_cache.record_publication_planning(
            recorder.reads(),
            stats.item_evictions() + stats.neighbor_evictions() + stats.simhash_evictions(),
        );
    }
    let Some(staged) = NonZeroUsize::new(staged) else {
        return Ok(StagedEffects::NoneFits);
    };
    Ok(StagedEffects::Prefix {
        staged,
        retained: OfferedVectorBuild::publication(retain, session).map(Box::new),
    })
}

/// Starts workers scoring `effects`' upcoming inserts beside the planner.
///
/// Workers read a snapshot of their own, because planning writes through its
/// transaction. Nothing has committed to the generation since the session's
/// checkpoint, since publication is its sole writer. Tenant-partitioned
/// generations plan alone: each entity would need its own partition's graph.
///
/// Workers only save the planner work, so a failure here leaves it to plan
/// alone and report whatever is wrong, per entity.
async fn start_presearch<D: Distance + 'static>(
    db: &Db,
    target: &VectorPlanTarget<'_>,
    definition: &ValidatedVectorIndexDefinition,
    effects: &[QueuedVectorEffect],
    resources: &VectorPublicationResources,
    session: &mut CheckedOutSession<D>,
) -> Option<vector::PresearchRun<D>> {
    try_start_presearch(db, target, definition, effects, resources, session)
        .await
        .unwrap_or_else(|error| {
            tracing::debug!(%error, "vector publication plans without workers");
            None
        })
}

async fn try_start_presearch<D: Distance + 'static>(
    db: &Db,
    target: &VectorPlanTarget<'_>,
    definition: &ValidatedVectorIndexDefinition,
    effects: &[QueuedVectorEffect],
    resources: &VectorPublicationResources,
    session: &mut CheckedOutSession<D>,
) -> Result<Option<vector::PresearchRun<D>>> {
    let (Some(workers), VectorPhysicalLayout::Unpartitioned { physical_index_id }) =
        (resources.presearch_workers, target.layout)
    else {
        return Ok(None);
    };
    #[cfg(test)]
    if vector::PRESEARCH_START_FAILS
        .try_with(|fails| fails.replace(!fails.get()))
        .unwrap_or(false)
    {
        return Err(crate::error::HelixDbError::InvariantViolation(
            "injected pre-search start failure".to_string(),
        ));
    }
    let handle = target.physical::<D>(physical_index_id)?;
    let index = VectorIndex::<D>::from_generation(&handle)
        .with_simhasher_registry(Arc::clone(&resources.simhasher_registry))
        .with_batch_reads(resources.batch_reads);
    let jobs = effects
        .iter()
        .map(|effect| {
            effect.replacement.as_ref().map(|replacement| {
                let document = VectorIndexedDocument {
                    partition: replacement.partition().clone(),
                    vector: replacement.vector().to_vec(),
                };
                let layer = deterministic_layer(
                    target.index_id,
                    target.generation,
                    definition,
                    effect.entity_id,
                    &document,
                );
                vector::PresearchJob {
                    node_id: effect.entity_id.get(),
                    vector: document.vector,
                    layer,
                }
            })
        })
        .collect::<Vec<_>>();
    let changed = effects
        .iter()
        .map(|effect| effect.entity_id.get())
        .collect::<foldhash::HashSet<_>>();
    let snapshot = db.begin(slatedb::IsolationLevel::Snapshot)?;
    index
        .start_presearch(snapshot, jobs, changed, workers, session)
        .await
}
