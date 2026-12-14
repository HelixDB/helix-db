//! Deterministic interleaving and failure seams for publication tests.

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::oneshot;

use super::SelectedEntity;
use crate::encoding::v2::values::indexes::operation_queue::{
    QueuedOperationId, QueuedVectorReplacement,
};
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::text::active_batch::QueuedTextEffect;
use crate::index_lifecycle::vector::publication::QueuedVectorEffect;
use crate::index_lifecycle::work::TextPartition;
use crate::index_lifecycle::IndexElementKind;

/// Test-only controls installed on one publisher.
#[derive(Debug, Default)]
pub(crate) struct PublicationHooks {
    /// Stops automatic scheduling so tests drive publication explicitly.
    pub(crate) paused: AtomicBool,
    /// Signals `reached` once a vector attempt's transaction is open and
    /// waits for `release` before planning.
    pub(crate) before_planning: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
    /// Signals `reached` after staging and waits for `release` before commit.
    pub(crate) before_commit: Mutex<Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>>,
    /// Fails the next attempt after staging, before commit.
    pub(crate) fail_before_commit: AtomicBool,
    /// Fails the next vector attempt after its commit, as a post-commit
    /// cache invariant violation would.
    pub(crate) fail_after_commit: AtomicBool,
    /// Reports the next text or discard attempt's successful commit as
    /// uncertain, as a commit whose response was lost would be.
    pub(crate) uncertain_after_commit: AtomicBool,
    /// Reports the next text attempt as an uncertain commit without
    /// committing it, as a commit whose write was lost would be.
    pub(crate) uncertain_without_commit: AtomicBool,
    /// Row-batch fetch policy of the last staged vector attempt's
    /// mutation indexes.
    pub(crate) batch_reads: Mutex<Option<crate::batch_reads::BatchReads>>,
    /// Failures injected into planning an entity whose newest selected
    /// operation is the key, so a newer operation supersedes one.
    pub(crate) planning_failures: Mutex<HashMap<QueuedOperationId, InjectedPlanningFailure>>,
}

/// A failure injected into planning one entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InjectedPlanningFailure {
    /// The entity plans as a corrupt payload would, so planning fails the
    /// same way on every attempt: a vector replacement of the wrong
    /// dimension, or a text effect naming the other element kind.
    Corrupt,
    /// Planning the entity fails with an object-store error, as an
    /// outage would.
    Unavailable,
}

impl PublicationHooks {
    /// The failure injected into planning each of `selection`'s
    /// entities, in order.
    pub(crate) fn planning_failures(
        &self,
        selection: &[SelectedEntity<'_>],
    ) -> Vec<Option<InjectedPlanningFailure>> {
        let failures = self.planning_failures.lock();
        selection
            .iter()
            .map(|selected| {
                selected
                    .taken()
                    .last()
                    .and_then(|newest| failures.get(&newest.id()).copied())
            })
            .collect()
    }
}

/// Gives every effect `injected` corrupts a replacement of the wrong
/// dimension.
pub(crate) fn corrupt_vector_effects(
    effects: Vec<QueuedVectorEffect>,
    injected: &[Option<InjectedPlanningFailure>],
) -> Vec<QueuedVectorEffect> {
    effects
        .into_iter()
        .zip(injected)
        .map(|(effect, injected)| match injected {
            Some(InjectedPlanningFailure::Corrupt) => QueuedVectorEffect {
                replacement: Some(
                    QueuedVectorReplacement::try_new(
                        TextPartition::Unpartitioned,
                        Arc::from([0.5_f32; 3]),
                    )
                    .expect("a finite vector is a valid replacement"),
                ),
                ..effect
            },
            Some(InjectedPlanningFailure::Unavailable) | None => effect,
        })
        .collect()
}

/// Names the other element kind in every effect `injected` corrupts.
pub(crate) fn corrupt_text_effects(
    effects: Vec<QueuedTextEffect>,
    injected: &[Option<InjectedPlanningFailure>],
) -> Vec<QueuedTextEffect> {
    effects
        .into_iter()
        .zip(injected)
        .map(|(mut effect, injected)| {
            if *injected == Some(InjectedPlanningFailure::Corrupt) {
                effect.entity.kind = match effect.entity.kind {
                    IndexElementKind::Node => IndexElementKind::Edge,
                    IndexElementKind::Edge => IndexElementKind::Node,
                };
            }
            effect
        })
        .collect()
}

/// Fails planning with an object-store error at the first entity
/// `injected` makes unavailable, if any.
pub(crate) fn fail_unavailable<T>(
    planned: Result<T>,
    injected: &[Option<InjectedPlanningFailure>],
    failed: impl FnOnce(usize, HelixDbError) -> Result<T>,
) -> Result<T> {
    let Some(position) = injected
        .iter()
        .position(|injected| *injected == Some(InjectedPlanningFailure::Unavailable))
    else {
        return planned;
    };
    failed(
        position,
        HelixDbError::ObjectStore(slatedb::object_store::Error::Generic {
            store: "injected",
            source: "injected planning outage".into(),
        }),
    )
}
