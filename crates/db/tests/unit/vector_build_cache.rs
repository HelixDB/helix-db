//! Production contracts for the retained vector build planning cache.
//!
//! This test child of the vector planning cache exercises the
//! driver-owned [`VectorBuildCache`] against canonical operation and index
//! records written by the production lifecycle entry points. The sessions it
//! retains hold only fixture SimHashes, so no vector row family is written.
//! The budget contracts then bound retained build and publication sessions
//! in count, trim them to their max-min fair share off the executor, and
//! shrink checked-out sessions to their rebound share.

use std::num::NonZeroU64;

use slatedb::object_store::memory::InMemory;
use slatedb::{Db, IsolationLevel};

use super::super::activate::{step_build, AppliedStateCheck};
use super::super::rows::{corruption, scoped_index_key};
use super::super::{bulk, VectorStepResult};
use super::*;
use crate::config::{
    IndexLifecycleScanTuning, SearchIndexBackfillLimits, VectorBulkBuildTuning,
    VectorIndexDefinition,
};
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::{DataKey, DataKeyKind, NodePropertyKey, ScopedKey};
use crate::encoding::v2::values::decode_index_record;
use crate::error::HelixDbError;
use crate::index_lifecycle::lifecycle::{create_index_operation, InitialBuildProgress};
use crate::index_lifecycle::outbox::IndexOperationStepResult;
use crate::index_lifecycle::{
    IndexCursor, IndexDdlReceipt, IndexId, IndexScopeGates, OperationCounters, PrefixScanProgress,
    SourceScanProgress, ValidatedDynamicIndexDefinition, ValidatedVectorIndexDefinition,
    VectorBuildProgress, VectorBuildStage,
};
use crate::migrations::startup::bootstrap_writer;
use crate::search::vector::VectorDistanceMetric;

type Euclidean = vector::distance::Euclidean;

/// Creates one vector build and returns its canonical operation and index records.
async fn create_build(
    db: &Db,
    scope: DataScope,
    property: &str,
) -> (IndexOperationRecord, IndexRecordV2) {
    let definition = ValidatedDynamicIndexDefinition::Vector(
        ValidatedVectorIndexDefinition::try_from_runtime(
            &VectorIndexDefinition::new_node(
                "Document",
                property,
                3,
                VectorDistanceMetric::Euclidean,
            )
            .expect("contract vector definition validates"),
        )
        .expect("contract V2 vector definition validates"),
    );
    let upper_bound = IndexCursor::try_new(
        DataKey::Data {
            scope,
            kind: DataKeyKind::NodeProperty(NodePropertyKey::new(1)),
        }
        .to_bytes(),
    )
    .expect("source key is a valid cursor");
    let IndexDdlReceipt::Accepted { operation_id, .. } = create_index_operation(
        db,
        scope,
        definition.clone(),
        helix_planner::ir::IndexCreateMode::ErrorIfExists,
        InitialBuildProgress::vector(upper_bound),
    )
    .await
    .expect("contract vector build is enqueued") else {
        panic!("a new vector definition enqueues a build");
    };
    let operation = crate::encoding::v2::values::decode_operation_record(
        &db.get(crate::index_lifecycle::outbox::scoped_operation_key(
            scope,
            operation_id,
        ))
        .await
        .expect("contract operation is readable")
        .expect("contract operation exists"),
    )
    .expect("contract operation decodes");
    let record = decode_index_record(
        &db.get(scoped_index_key(
            scope,
            ScopedKey::index_record(definition.identity()),
        ))
        .await
        .expect("contract index record is readable")
        .expect("contract index record exists"),
    )
    .expect("contract index record decodes");
    (operation, record)
}

/// Proves which steps offer their session, and the budget that bounds them.
///
/// Only a step progressing to another Scan offers a session. The committed
/// state crosses the outbox boundary with a diagnostic that names it without
/// exposing its rows, and source-scan planning and storage errors return
/// from the step without offering a session.
#[tokio::test]
async fn only_scan_steps_offer_a_session_and_the_budget_bounds_them() {
    let db = Db::builder(
        "vector-build-cache-production-contracts",
        Arc::new(InMemory::new()),
    )
    .build()
    .await
    .expect("contract database opens");
    bootstrap_writer(&db)
        .await
        .expect("contract database bootstraps");
    let scope = DataScope::LegacyUnscoped;
    let (first, first_record) = create_build(&db, scope, "embedding").await;
    let source_cursor = |entity_id| {
        IndexCursor::try_new(
            DataKey::Data {
                scope,
                kind: DataKeyKind::NodeProperty(NodePropertyKey::new(entity_id)),
            }
            .to_bytes(),
        )
        .expect("source key is a valid cursor")
    };
    let cache = VectorBuildCache::new(NonZeroU64::new(1 << 20).expect("budget is positive"));

    let execution = VectorStepResult::ordinary(IndexOperationStepResult::Progressed(
        first.progress().clone(),
    ))
    .retaining(
        &first,
        &first_record,
        cache.checkout_fresh::<Euclidean>().await,
    )
    .into_execution();
    assert!(format!("{execution:?}").contains("CommittedStepState::VectorBuild"));
    let validate = IndexOperationStepResult::Progressed(IndexOperationProgress::VectorBuild(
        VectorBuildProgress::Constructing(VectorBuildStage::ValidateDescriptor(
            PrefixScanProgress {
                cursor: None,
                counters: OperationCounters::default(),
            },
        )),
    ));
    for result in [validate, IndexOperationStepResult::TransientFailure] {
        let execution = VectorStepResult::ordinary(result)
            .retaining(
                &first,
                &first_record,
                cache.checkout_fresh::<Euclidean>().await,
            )
            .into_execution();
        assert!(
            !format!("{execution:?}").contains("CommittedStepState::VectorBuild"),
            "no later step checks out this session"
        );
    }

    // Planning errors cross the step unchanged, before any session is offered.
    let ValidatedDynamicIndexDefinition::Vector(definition) = first_record.definition() else {
        panic!("contract index is a vector index");
    };
    let transaction = db
        .begin(IsolationLevel::Snapshot)
        .expect("contract step transaction opens");
    assert!(matches!(
        step_build::<Euclidean>(
            &db,
            &transaction,
            scope,
            &first,
            &first_record,
            definition,
            &VectorBuildStage::Scan(SourceScanProgress {
                inclusive_upper_bound: source_cursor(1),
                cursor: Some(source_cursor(2)),
                counters: OperationCounters::default(),
            }),
            AppliedStateCheck::InTransaction,
            SearchIndexBackfillLimits::default().batch(),
            IndexLifecycleScanTuning::default(),
            Arc::new(vector::SimHasherRegistry::default()),
            crate::batch_reads::BatchReads::Single,
            &cache,
            &bulk::BulkBuilds::new(
                VectorBulkBuildTuning::disabled(),
                0,
                0,
                crate::index_lifecycle::worker::IndexWorkerWakeHandle::default(),
                cache.seam().clone(),
            ),
        )
        .await,
        Err(HelixDbError::IndexCatalogCorruption(_))
    ));
    db.close().await.expect("contract database closes");
    // A scan that still has source rows to read reaches closed storage.
    assert!(step_build::<Euclidean>(
        &db,
        &transaction,
        scope,
        &first,
        &first_record,
        definition,
        &VectorBuildStage::Scan(SourceScanProgress {
            inclusive_upper_bound: source_cursor(1),
            cursor: None,
            counters: OperationCounters::default(),
        }),
        AppliedStateCheck::InTransaction,
        SearchIndexBackfillLimits::default().batch(),
        IndexLifecycleScanTuning::default(),
        Arc::new(vector::SimHasherRegistry::default()),
        crate::batch_reads::BatchReads::Single,
        &cache,
        &bulk::BulkBuilds::new(
            VectorBulkBuildTuning::disabled(),
            0,
            0,
            crate::index_lifecycle::worker::IndexWorkerWakeHandle::default(),
            cache.seam().clone(),
        ),
    )
    .await
    .is_err());

    budget_contracts(&first, &first_record).await;
}

/// A retained session is checked out only as the distance kernel it was
/// retained as.
///
/// A checkout of its owner at its checkpoint as another kernel takes the
/// session out and plans with a fresh one, under the lease the retained bytes
/// set. No index changes its metric under one record revision, so only a
/// contract can ask for it.
#[tokio::test]
async fn a_retained_session_is_reused_only_as_its_own_distance_kernel() {
    type Cosine = vector::distance::Cosine;
    const BUDGET: usize = 1 << 20;
    let db = Db::builder(
        "vector-build-cache-kernel-contracts",
        Arc::new(InMemory::new()),
    )
    .build()
    .await
    .expect("contract database opens");
    bootstrap_writer(&db)
        .await
        .expect("contract database bootstraps");
    let (operation, record) = create_build(&db, DataScope::LegacyUnscoped, "embedding").await;
    let checkpoint = VectorBuildCheckpoint::new(&operation, &record, operation.progress().clone());
    let cache = VectorBuildCache::new(
        NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive"),
    );
    let retain_build = || async {
        cache
            .after_commit(
                checkpoint.operation_id,
                CommittedOperationStep::Progressed,
                build_offer(&cache, &checkpoint, 8),
            )
            .await;
    };

    // A build step of another kernel gets a fresh session, and the retained
    // Euclidean one is gone.
    retain_build().await;
    let other = cache.checkout::<Cosine>(&checkpoint).await;
    assert_eq!(
        (other.simhash_count(), other.max_payload_bytes()),
        (0, BUDGET)
    );
    assert!(retained_sizes(&cache).is_empty());
    drop(other);
    retain_build().await;
    assert_eq!(
        cache
            .checkout::<Euclidean>(&checkpoint)
            .await
            .simhash_count(),
        8,
        "its own kernel resumes it"
    );

    // A publication attempt's lease demands what it resumes with plus the
    // larger of that and its allowance. The other kernel's session sets that
    // demand and is then dropped.
    let gates = IndexScopeGates::default();
    let target = publication_target(1);
    let reuse = VectorPublicationCheckpoint {
        target,
        index_record_revision: record.revision(),
        commit: NonZeroU64::MIN,
    };
    let allowance = BUDGET / MAX_RETAINED_PUBLICATIONS;
    let retain = || {
        retain_publication(
            &cache,
            &gates,
            target,
            record.revision(),
            8,
            PublicationBacklog::Pending,
        )
    };
    retain().await;
    let permit = gates.publication_permit(target).await;
    let other = cache
        .checkout_publication::<Cosine>(&permit, Some(&reuse), NonZeroU64::MIN)
        .await;
    assert_eq!(
        (other.simhash_count(), other.max_payload_bytes()),
        (0, session_bytes(8) + allowance)
    );
    assert!(retained_sizes(&cache).is_empty());
    drop((other, permit));
    retain().await;
    let permit = gates.publication_permit(target).await;
    let own = cache
        .checkout_publication::<Euclidean>(&permit, Some(&reuse), NonZeroU64::MIN)
        .await;
    assert_eq!(
        (own.simhash_count(), own.max_payload_bytes()),
        (8, session_bytes(8) + allowance)
    );
    drop((own, permit));
    db.close().await.expect("contract database closes");
}

/// Bytes one retained session of `simhashes` fixture SimHashes charges: its
/// namespace plus one SimHash entry each.
const fn session_bytes(simhashes: usize) -> usize {
    4_096 + simhashes * (104 + core::mem::size_of::<u64>())
}

/// Offers a build session of `simhashes` fixture SimHashes, created under a
/// 1 MiB budget, as committed at `checkpoint`.
fn build_offer(
    cache: &VectorBuildCache,
    checkpoint: &VectorBuildCheckpoint,
    simhashes: u64,
) -> Option<CommittedStepState> {
    Some(CommittedStepState::VectorBuild(Box::new(
        OfferedVectorBuild::for_tests(
            cache,
            VectorPlanningCheckpoint::Build(checkpoint.clone()),
            VectorBuildSession::<Euclidean>::with_test_simhashes(
                NonZeroU64::new(1 << 20).expect("session budget is positive"),
                simhashes,
            ),
        ),
    )))
}

/// Retains a publication session of `simhashes` fixture SimHashes for `target`.
async fn retain_publication(
    cache: &VectorBuildCache,
    gates: &IndexScopeGates,
    target: QueueTarget,
    revision: crate::index_lifecycle::IndexRevision,
    simhashes: u64,
    backlog: PublicationBacklog,
) {
    let permit = gates.publication_permit(target).await;
    let offered = OfferedVectorBuild::for_tests(
        cache,
        VectorPlanningCheckpoint::Publication(VectorPublicationCheckpoint {
            target,
            index_record_revision: revision,
            commit: NonZeroU64::MIN,
        }),
        VectorBuildSession::<Euclidean>::with_test_simhashes(
            NonZeroU64::new(1 << 20).expect("session budget is positive"),
            simhashes,
        ),
    );
    cache.retain_publication(&permit, offered, backlog).await;
}

/// Returns the queue target of fixture index `index`.
fn publication_target(index: u64) -> QueueTarget {
    QueueTarget::new(
        DataScope::LegacyUnscoped,
        IndexId::new(index).expect("fixture index id is positive"),
        IndexGenerationId::initial(),
    )
}

/// Returns the bytes of every retained session, least recently committed first.
fn retained_sizes(cache: &VectorBuildCache) -> Vec<usize> {
    cache
        .retained
        .try_lock()
        .expect("no rebalance is trimming the retained sessions")
        .iter()
        .map(|retained| retained.session.retained_bytes())
        .collect()
}

/// Returns the targets of every retained publication session, none of which
/// reports a build checkpoint.
fn retained_publications(cache: &VectorBuildCache) -> Vec<QueueTarget> {
    cache
        .retained
        .try_lock()
        .expect("no rebalance is trimming the retained sessions")
        .iter()
        .filter_map(|retained| match &retained.checkpoint {
            VectorPlanningCheckpoint::Publication(checkpoint) => {
                assert!(retained.build_checkpoint().is_none());
                Some(checkpoint.target)
            }
            VectorPlanningCheckpoint::Build(_) => None,
        })
        .collect()
}

/// Proves the shared planning budget bounds, trims, and rebinds sessions.
///
/// Builds beyond the retained-build bound evict the least recently committed
/// build. Publication commits beyond their bound evict the oldest drained
/// session, or are dropped when every retained target still has work. A
/// commit that leaves sessions over their max-min fair share trims them on
/// the blocking pool, and a drained session left no spare budget is dropped.
/// A checkout shrinks a reused session to the class caps of its share, and a
/// checked-out session shrinks at its next entity boundary when its share
/// fell, keeping everything when it rose. A shrink that panics on the
/// blocking pool resumes the panic in the caller, and one that fails yields
/// no session.
async fn budget_contracts(operation: &IndexOperationRecord, record: &IndexRecordV2) {
    let first = VectorBuildCheckpoint::new(operation, record, operation.progress().clone());
    let another = || VectorBuildCheckpoint {
        operation_id: IndexOperationId::new_v4(),
        ..first.clone()
    };

    // The retained-build bound evicts the least recently committed build.
    let cache = VectorBuildCache::new(NonZeroU64::new(1 << 20).expect("budget is positive"));
    let checkpoints = core::iter::once(first.clone())
        .chain((0..MAX_RETAINED_VECTOR_BUILDS).map(|_| another()))
        .collect::<Vec<_>>();
    for checkpoint in &checkpoints {
        cache
            .after_commit(
                checkpoint.operation_id,
                CommittedOperationStep::Progressed,
                build_offer(&cache, checkpoint, 0),
            )
            .await;
    }
    assert_eq!(
        cache
            .retained
            .try_lock()
            .expect("no rebalance is trimming the retained sessions")
            .iter()
            .filter_map(|retained| retained.build_checkpoint().cloned())
            .collect::<Vec<_>>(),
        checkpoints[1..].to_vec()
    );

    // Past the publication bound the oldest drained session is evicted; with
    // every retained target pending, the newest session is dropped instead.
    let gates = IndexScopeGates::default();
    let cache = VectorBuildCache::new(NonZeroU64::new(1 << 20).expect("budget is positive"));
    let bound = u64::try_from(MAX_RETAINED_PUBLICATIONS).expect("bound fits u64");
    for index in 1..bound {
        retain_publication(
            &cache,
            &gates,
            publication_target(index),
            record.revision(),
            0,
            PublicationBacklog::Pending,
        )
        .await;
    }
    for (index, backlog) in [
        (bound, PublicationBacklog::Drained),
        (bound + 1, PublicationBacklog::Pending),
        (bound + 2, PublicationBacklog::Pending),
    ] {
        retain_publication(
            &cache,
            &gates,
            publication_target(index),
            record.revision(),
            0,
            backlog,
        )
        .await;
    }
    assert_eq!(
        retained_publications(&cache),
        (1..bound)
            .chain([bound + 1])
            .map(publication_target)
            .collect::<Vec<_>>()
    );

    // Two builds over half the budget each are trimmed to their fair share,
    // and a drained session no longer fits the budget they leave.
    const TRIMMED_BUDGET: usize = 64 * 1024;
    let cache = VectorBuildCache::new(
        NonZeroU64::new(u64::try_from(TRIMMED_BUDGET).expect("budget fits u64"))
            .expect("budget is positive"),
    );
    let second = another();
    for checkpoint in [&first, &second] {
        cache
            .after_commit(
                checkpoint.operation_id,
                CommittedOperationStep::Progressed,
                build_offer(&cache, checkpoint, 400),
            )
            .await;
    }
    let sizes = retained_sizes(&cache);
    assert_eq!(sizes.len(), 2);
    assert!(
        sizes
            .iter()
            .all(|size| *size <= TRIMMED_BUDGET / 2 && *size < session_bytes(400)),
        "{sizes:?}"
    );
    retain_publication(
        &cache,
        &gates,
        publication_target(1),
        record.revision(),
        100,
        PublicationBacklog::Drained,
    )
    .await;
    assert!(retained_sizes(&cache).iter().sum::<usize>() <= TRIMMED_BUDGET);
    assert!(
        retained_sizes(&cache)
            .get(2)
            .is_none_or(|drained| *drained < session_bytes(100)),
        "a drained session keeps only spare budget"
    );

    // A reused session is shrunk to the class caps of its share at checkout.
    const CHECKOUT_BUDGET: u64 = 128 * 1024;
    let cache = VectorBuildCache::new(NonZeroU64::new(CHECKOUT_BUDGET).expect("positive"));
    cache
        .after_commit(
            first.operation_id,
            CommittedOperationStep::Progressed,
            build_offer(&cache, &first, 400),
        )
        .await;
    assert_eq!(retained_sizes(&cache), vec![session_bytes(400)]);
    let reused = cache.checkout::<Euclidean>(&first).await;
    assert!(
        (1..400).contains(&reused.simhash_count()),
        "{}",
        reused.simhash_count()
    );
    drop(reused);

    // A checked-out session shrinks at its next entity when its share falls
    // and keeps every entry when it rises again.
    let mut planning = cache.checkout_fresh::<Euclidean>().await;
    planning.session = VectorBuildSession::with_test_simhashes(
        NonZeroU64::new(1 << 20).expect("session budget is positive"),
        100,
    );
    let joining = cache.checkout_fresh::<Euclidean>().await;
    planning.rebind().await;
    let halved = planning.simhash_count();
    assert!((1..100).contains(&halved), "{halved}");
    assert_eq!(planning.bound.get(), CHECKOUT_BUDGET / 2);
    drop(joining);
    retain_publication(
        &cache,
        &gates,
        publication_target(2),
        record.revision(),
        0,
        PublicationBacklog::Pending,
    )
    .await;
    planning.rebind().await;
    assert!(planning.bound.get() > CHECKOUT_BUDGET / 2);
    assert_eq!(planning.simhash_count(), halved);
    drop(planning);

    // Shrinks run on the blocking pool: a failure yields no session and a
    // panic resumes in the caller.
    assert!(
        shrink_off_executor(0_u8, |_| Err(corruption("contract shrink fails")))
            .await
            .is_none()
    );
    let panicked = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(
        shrink_off_executor(0_u8, |_| panic!("contract shrink panics")),
    ))
    .await;
    assert!(panicked.is_err(), "a panicking shrink resumes its panic");
}

/// Holds `cache`'s retained sessions, so every planning checkout and
/// retention waits until the returned guard drops.
#[cfg(feature = "index-lifecycle-testing")]
pub(crate) async fn hold_planning_sessions(cache: &VectorBuildCache) -> impl Send + use<> {
    Arc::clone(&cache.retained).lock_owned().await
}

/// Returns how many holders of `cache`'s retained-session lock exist outside
/// the cache: held guards plus checkouts or retentions waiting for one.
#[cfg(feature = "index-lifecycle-testing")]
pub(crate) fn planning_session_lock_holders(cache: &VectorBuildCache) -> usize {
    Arc::strong_count(&cache.retained) - 1
}
