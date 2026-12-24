//! Persisted-graph equivalence and throughput contracts for vector source backfill.
//!
//! The golden digest pins every physical vector row produced by a deterministic
//! Euclidean build. Its components are small integers, so every squared
//! distance is exact in `f32` and the contract does not depend on SIMD
//! summation order. Equivalence contracts compare complete row sets built under
//! different step boundaries and cache policies inside one process, and the
//! retained-cache contracts prove that failed, stale, blocked, and aborted
//! steps never let planning state outlive the rows it mirrors.

use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use bytes::Bytes;
use sha2::{Digest, Sha256};
use slatedb::object_store::memory::InMemory;
use slatedb::{Db, IsolationLevel};

use super::super::driver_contracts::{
    create_build, drive_one, drive_to_terminal, driver, mapping_values, read_index, read_operation,
    source_cursor, source_key, test_db,
};
use super::super::VectorIndexDriver;
use super::*;
use crate::config::{SearchIndexBackfillLimits, SearchIndexBatchLimits, VectorIndexDefinition};
use crate::encoding::property::property_value::PropertyValue;
use crate::encoding::property::Property;
use crate::encoding::v2::keys::indexes::vector::VectorStorageLane;
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::{DataKey, DataKeyKind, IndexEntity};
use crate::encoding::v2::values::property::encode_properties;
use crate::index_lifecycle::lifecycle::drop_index_operation;
use crate::index_lifecycle::outbox::{DriverPreparation, IndexOperationDriver};
use crate::index_lifecycle::{
    IndexCursor, IndexDdlReceipt, IndexElementKind, IndexEntityId, IndexId, IndexScopeGates,
    IndexStateV2, OperationCounters, PhysicalGeneration, SourceScanProgress, TextPartition,
    ValidatedDynamicIndexDefinition, ValidatedVectorIndexDefinition, VectorBuildProgress,
    VectorBuildStage, VectorPhysicalIndexId, VectorPhysicalLayout,
};
use crate::migrations::startup::bootstrap_writer;
use crate::search::vector::VectorDistanceMetric;

/// Source entities in [`euclidean_golden_fixture`].
const GOLDEN_ENTITIES: u64 = 320;
/// Vector dimension of [`euclidean_golden_fixture`].
const GOLDEN_DIMENSION: usize = 8;

/// SHA-256 over every physical row of [`euclidean_golden_fixture`].
const EUCLIDEAN_GOLDEN_DIGEST: &str =
    "805ae4c6120ed75d9ddb0027da2191f6968f5abd65a991c88ad067d6c54ad76c";
/// Physical row count of [`euclidean_golden_fixture`].
const EUCLIDEAN_GOLDEN_ROWS: usize = 11_686;

/// Deterministic 64-bit mixer used to derive fixture components.
fn splitmix64(state: u64) -> u64 {
    let mut mixed = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    mixed ^ (mixed >> 31)
}

/// Returns one fixture component seed for an entity and dimension.
fn component_seed(entity_id: u64, component: usize) -> u64 {
    splitmix64(
        entity_id
            .wrapping_mul(1_000_003)
            .wrapping_add(component as u64),
    )
}

/// Returns small integer components whose squared distances are exact in `f32`.
fn integral_vector(entity_id: u64, dimension: usize) -> Vec<f32> {
    (0..dimension)
        .map(|component| (component_seed(entity_id, component) % 16) as f32)
        .collect()
}

/// Returns non-zero components in `[-1, 1)` for cosine fixtures.
fn unit_range_vector(entity_id: u64, dimension: usize) -> Vec<f32> {
    (0..dimension)
        .map(|component| {
            let bits = component_seed(entity_id, component) >> 40;
            bits as f32 / (1_u64 << 23) as f32 - 1.0
        })
        .collect()
}

fn vector_definition(
    dimension: usize,
    metric: VectorDistanceMetric,
) -> ValidatedDynamicIndexDefinition {
    let runtime = VectorIndexDefinition::new_node("Document", "embedding", dimension, metric)
        .expect("fixture vector definition validates");
    ValidatedDynamicIndexDefinition::Vector(
        ValidatedVectorIndexDefinition::try_from_runtime(&runtime)
            .expect("fixture V2 vector definition validates"),
    )
}

/// Writes `count` source nodes in bounded transactions.
async fn seed_sources(db: &Db, scope: DataScope, count: u64, vector: impl Fn(u64) -> Vec<f32>) {
    for chunk_start in (0..count).step_by(1_024) {
        let transaction = db
            .begin(IsolationLevel::Snapshot)
            .expect("fixture source transaction opens");
        for entity_id in chunk_start..count.min(chunk_start + 1_024) {
            transaction
                .put(
                    source_key(scope, entity_id),
                    encode_properties(&[
                        Property::new("$label", PropertyValue::String("Document".to_string())),
                        Property::new("embedding", PropertyValue::F32Array(vector(entity_id))),
                    ]),
                )
                .expect("fixture source stages");
            crate::index_lifecycle::label_source::testing::stage_member(
                &transaction,
                scope,
                IndexElementKind::Node,
                "Document",
                entity_id,
            )
            .await;
        }
        transaction
            .commit()
            .await
            .expect("fixture source chunk commits");
    }
}

/// Wall-clock evidence for one complete build.
struct BuildReport {
    physical_index_id: VectorPhysicalIndexId,
    steps: u64,
    elapsed: Duration,
    /// Elapsed time when source scanning finished.
    scan_elapsed: Duration,
    /// Elapsed time when each quarter of the source entities was admitted.
    quarter_elapsed: [Duration; 4],
}

/// Returns cumulative admitted source entities, or `u64::MAX` after the scan.
async fn admitted_entities(db: &Db, scope: DataScope, operation_id: IndexOperationId) -> u64 {
    let operation = read_operation(db, scope, operation_id).await;
    let IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
        VectorBuildStage::Scan(progress),
    )) = operation.progress()
    else {
        return u64::MAX;
    };
    progress.counters.entities
}

/// Drives one build to activation with `driver`, returning timing evidence.
async fn build_to_active(
    db: &Db,
    scope: DataScope,
    definition: &ValidatedDynamicIndexDefinition,
    count: u64,
    driver: &VectorIndexDriver,
    limits: SearchIndexBatchLimits,
) -> BuildReport {
    let (build_id, _, _) = create_build(db, scope, definition, count - 1).await;
    let mut claim_sequence = 1;
    let mut steps = 0_u64;
    let mut quarter_elapsed = [Duration::ZERO; 4];
    let mut next_quarter = 0_usize;
    let mut scan_elapsed = None;
    let started = Instant::now();
    loop {
        steps += 1;
        let step = drive_one(db, driver, build_id, &mut claim_sequence, limits).await;
        let admitted = admitted_entities(db, scope, build_id).await;
        while next_quarter < quarter_elapsed.len()
            && admitted >= count * (next_quarter as u64 + 1) / 4
        {
            quarter_elapsed[next_quarter] = started.elapsed();
            next_quarter += 1;
        }
        if admitted == u64::MAX && scan_elapsed.is_none() {
            scan_elapsed = Some(started.elapsed());
        }
        match step {
            CommittedOperationStep::Progressed => {}
            CommittedOperationStep::Completed => break,
            CommittedOperationStep::Blocked | CommittedOperationStep::TransientFailure => {
                panic!("vector fixture build stopped at {step:?}")
            }
        }
    }
    let elapsed = started.elapsed();
    let active = read_index(db, scope, definition).await;
    let IndexStateV2::Active {
        physical:
            PhysicalGeneration::Vector {
                layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                ..
            },
        ..
    } = active.state()
    else {
        panic!("completed fixture build is active and unpartitioned");
    };
    BuildReport {
        physical_index_id: *physical_index_id,
        steps,
        elapsed,
        scan_elapsed: scan_elapsed.expect("completed build left its source scan"),
        quarter_elapsed,
    }
}

/// Returns every physical vector row of `physical_index_id`, sorted by key.
async fn physical_vector_rows(
    db: &Db,
    scope: DataScope,
    physical_index_id: VectorPhysicalIndexId,
) -> Vec<(Bytes, Bytes)> {
    let mut result = Vec::new();
    for lane in VectorStorageLane::ALL {
        let prefix = DataKey::Data {
            scope,
            kind: DataKeyKind::Vector(lane.prefix_key(physical_index_id.get())),
        }
        .to_bytes();
        let mut rows = db
            .scan_prefix(prefix, ..)
            .await
            .expect("physical vector lane scans");
        while let Some(row) = rows.next().await.expect("physical vector row reads") {
            result.push((row.key, row.value));
        }
    }
    result.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    result
}

/// Returns the physical row count and SHA-256 over every sorted key/value pair.
async fn physical_digest(
    db: &Db,
    scope: DataScope,
    physical_index_id: VectorPhysicalIndexId,
) -> (usize, String) {
    let rows = physical_vector_rows(db, scope, physical_index_id).await;
    let mut digest = Sha256::new();
    for (key, value) in &rows {
        digest.update((key.len() as u64).to_be_bytes());
        digest.update(key);
        digest.update((value.len() as u64).to_be_bytes());
        digest.update(value);
    }
    let bytes: [u8; 32] = digest.finalize().into();
    (
        rows.len(),
        bytes.iter().map(|byte| format!("{byte:02x}")).collect(),
    )
}

/// Builds the deterministic golden fixture and returns its complete digest.
async fn euclidean_golden_fixture(
    name: &str,
    driver: &VectorIndexDriver,
    limits: SearchIndexBatchLimits,
) -> (usize, String, u64) {
    let db = test_db(name).await;
    let scope = DataScope::LegacyUnscoped;
    let definition = vector_definition(GOLDEN_DIMENSION, VectorDistanceMetric::Euclidean);
    seed_sources(&db, scope, GOLDEN_ENTITIES, |entity_id| {
        integral_vector(entity_id, GOLDEN_DIMENSION)
    })
    .await;
    let report = build_to_active(&db, scope, &definition, GOLDEN_ENTITIES, driver, limits).await;
    let (rows, digest) = physical_digest(&db, scope, report.physical_index_id).await;
    db.close().await.expect("golden fixture database closes");
    (rows, digest, report.steps)
}

fn limits_with_output_operations(operations: u64) -> SearchIndexBatchLimits {
    let defaults = SearchIndexBackfillLimits::default().batch();
    SearchIndexBatchLimits::try_new(
        defaults.max_entities(),
        defaults.max_input_bytes(),
        NonZeroU64::new(operations).expect("fixture operation limit is positive"),
        defaults.max_output_bytes(),
        defaults.max_single_vector_output_bytes(),
    )
    .expect("fixture limits validate")
}

#[tokio::test]
async fn source_backfill_matches_the_pinned_physical_graph_golden() {
    let (rows, digest, steps) = euclidean_golden_fixture(
        "vector-build-golden-bounded-steps",
        &driver(),
        limits_with_output_operations(2_048),
    )
    .await;
    assert!(steps > 8, "fixture must span many bounded steps");
    assert_eq!(
        (rows, digest.as_str()),
        (EUCLIDEAN_GOLDEN_ROWS, EUCLIDEAN_GOLDEN_DIGEST)
    );
}

#[tokio::test]
async fn source_backfill_graph_is_independent_of_step_boundaries() {
    let defaults = SearchIndexBackfillLimits::default().batch();
    let thirteen_entities = SearchIndexBatchLimits::try_new(
        NonZeroUsize::new(13).expect("fixture entity limit is positive"),
        defaults.max_input_bytes(),
        defaults.max_output_operations(),
        defaults.max_output_bytes(),
        defaults.max_single_vector_output_bytes(),
    )
    .expect("thirteen-entity limits validate");
    for (name, limits) in [
        ("vector-build-golden-default-steps", defaults),
        (
            "vector-build-golden-thirteen-entity-steps",
            thirteen_entities,
        ),
    ] {
        let (rows, digest, _) = euclidean_golden_fixture(name, &driver(), limits).await;
        assert_eq!(
            (rows, digest.as_str()),
            (EUCLIDEAN_GOLDEN_ROWS, EUCLIDEAN_GOLDEN_DIGEST),
            "{name}"
        );
    }
}

/// The golden fixture driven one explicit step at a time.
struct GoldenBuild {
    db: Db,
    scope: DataScope,
    definition: ValidatedDynamicIndexDefinition,
    operation_id: IndexOperationId,
    claim_sequence: u64,
}

impl GoldenBuild {
    /// Seeds the golden sources and enqueues their build.
    async fn start(name: &str) -> Self {
        let db = test_db(name).await;
        let scope = DataScope::LegacyUnscoped;
        let definition = vector_definition(GOLDEN_DIMENSION, VectorDistanceMetric::Euclidean);
        seed_sources(&db, scope, GOLDEN_ENTITIES, |entity_id| {
            integral_vector(entity_id, GOLDEN_DIMENSION)
        })
        .await;
        let (operation_id, _, _) = create_build(&db, scope, &definition, GOLDEN_ENTITIES - 1).await;
        Self {
            db,
            scope,
            definition,
            operation_id,
            claim_sequence: 1,
        }
    }

    /// Claims and commits one bounded step through the outbox.
    async fn step(&mut self, driver: &VectorIndexDriver) -> CommittedOperationStep {
        drive_one(
            &self.db,
            driver,
            self.operation_id,
            &mut self.claim_sequence,
            limits_with_output_operations(2_048),
        )
        .await
    }

    /// Returns the durable operation record the next step starts from.
    async fn operation(&self) -> IndexOperationRecord {
        read_operation(&self.db, self.scope, self.operation_id).await
    }

    /// Completes the build and returns its physical row digest.
    async fn finish(mut self, driver: &VectorIndexDriver) -> (usize, String) {
        loop {
            match self.step(driver).await {
                CommittedOperationStep::Progressed => {}
                CommittedOperationStep::Completed => break,
                stopped @ (CommittedOperationStep::Blocked
                | CommittedOperationStep::TransientFailure) => {
                    panic!("golden build stopped at {stopped:?}")
                }
            }
        }
        let active = read_index(&self.db, self.scope, &self.definition).await;
        let IndexStateV2::Active {
            physical:
                PhysicalGeneration::Vector {
                    layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                    ..
                },
            ..
        } = active.state()
        else {
            panic!("completed golden build is active and unpartitioned");
        };
        let digest = physical_digest(&self.db, self.scope, *physical_index_id).await;
        self.db.close().await.expect("golden build database closes");
        digest
    }
}

/// Returns the checkpoint of the build session a driver most recently retained.
fn retained_checkpoint(driver: &VectorIndexDriver) -> Option<VectorBuildCheckpoint> {
    driver
        .build_cache
        .retained
        .try_lock()
        .expect("no commit is trimming the retained sessions")
        .iter()
        .rev()
        .find_map(|retained| retained.build_checkpoint().cloned())
}

/// Returns the checkpoint of the session a driver retains for one operation.
fn retained_checkpoint_for(
    driver: &VectorIndexDriver,
    operation_id: IndexOperationId,
) -> Option<VectorBuildCheckpoint> {
    driver
        .build_cache
        .retained
        .try_lock()
        .expect("no commit is trimming the retained sessions")
        .iter()
        .find_map(|retained| {
            retained
                .build_checkpoint()
                .filter(|checkpoint| checkpoint.operation_id == operation_id)
                .cloned()
        })
}

/// Returns the budget-charged bytes of the most recently retained Euclidean session.
fn retained_euclidean_bytes(driver: &VectorIndexDriver) -> Option<usize> {
    driver
        .build_cache
        .retained
        .try_lock()
        .expect("no commit is trimming the retained sessions")
        .builds
        .last()
        .map(|retained| {
            assert!(
                matches!(retained.session, RetainedSession::Euclidean(_)),
                "golden fixture retains a Euclidean session"
            );
            retained.session.retained_bytes()
        })
}

fn assert_golden(digest: (usize, String), context: &str) {
    assert_eq!(
        (digest.0, digest.1.as_str()),
        (EUCLIDEAN_GOLDEN_ROWS, EUCLIDEAN_GOLDEN_DIGEST),
        "{context}"
    );
}

#[tokio::test]
async fn committed_steps_retain_a_session_bounded_by_its_budget() {
    let budget = NonZeroU64::new(24 * 1024).expect("fixture budget is positive");
    let driver = driver().with_build_cache_bytes(budget);
    let mut build = GoldenBuild::start("vector-build-cache-budget").await;
    for _ in 0..4 {
        assert_eq!(
            build.step(&driver).await,
            CommittedOperationStep::Progressed
        );
        assert_eq!(
            retained_checkpoint(&driver).map(|checkpoint| checkpoint.progress),
            Some(build.operation().await.progress().clone()),
            "a committed step retains the checkpoint the next step starts from"
        );
        let retained = retained_euclidean_bytes(&driver).expect("session is retained");
        assert!(retained > 0);
        assert!(retained <= usize::try_from(budget.get()).expect("budget fits usize"));
    }
    assert_golden(
        build.finish(&driver).await,
        "eviction-bounded retained session",
    );
}

#[tokio::test]
async fn uncommitted_step_drops_its_session_and_the_retry_matches_golden() {
    let driver = driver();
    let mut build = GoldenBuild::start("vector-build-cache-uncommitted").await;
    for _ in 0..3 {
        assert_eq!(
            build.step(&driver).await,
            CommittedOperationStep::Progressed
        );
    }
    let operation = build.operation().await;
    assert!(retained_checkpoint(&driver).is_some());

    // Stage one step exactly as the outbox does, then abandon it the way a
    // failed, conflicted, or crashed commit does.
    let transaction = build
        .db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("abandoned step transaction opens");
    let execution = driver
        .step(
            &build.db,
            &transaction,
            build.scope,
            &operation,
            DriverPreparation::Nothing,
            limits_with_output_operations(2_048),
        )
        .await
        .expect("abandoned step stages");
    assert!(matches!(
        execution.committed_state(),
        Some(CommittedStepState::VectorBuild(_))
    ));
    drop(execution);
    transaction.rollback();
    assert!(
        retained_checkpoint(&driver).is_none(),
        "planning state of an uncommitted step must never be retained"
    );
    assert_eq!(build.operation().await.progress(), operation.progress());

    assert_eq!(
        build.step(&driver).await,
        CommittedOperationStep::Progressed
    );
    assert_eq!(
        retained_checkpoint(&driver).map(|checkpoint| checkpoint.progress),
        Some(build.operation().await.progress().clone())
    );
    assert_golden(
        build.finish(&driver).await,
        "retry after an uncommitted step",
    );
}

/// Progressed steps do not wait for their WAL upload, so a crash can lose
/// the newest committed steps. The build resumes from its last durable
/// checkpoint and redoes them to the golden graph, whether the planning
/// session retained from a lost step survives in the driver or not: it
/// mirrors rows that no longer exist, and its checkpoint never matches again.
#[tokio::test]
async fn a_lost_wal_tail_is_redone_to_the_golden_graph() {
    use helix_db_testkit::gated_wal::GatedWalStore;

    for keep_driver in [false, true] {
        let name = format!("vector-build-lost-wal-tail-{keep_driver}");
        let open = |store: &Arc<GatedWalStore>| {
            Db::builder(
                name.clone(),
                Arc::clone(store) as Arc<dyn slatedb::object_store::ObjectStore>,
            )
            .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
            .build()
        };
        let store = Arc::new(GatedWalStore::default());
        let db = open(&store).await.expect("lost-tail database opens");
        bootstrap_writer(&db)
            .await
            .expect("lost-tail database bootstraps V2 metadata");
        let scope = DataScope::LegacyUnscoped;
        let definition = vector_definition(GOLDEN_DIMENSION, VectorDistanceMetric::Euclidean);
        seed_sources(&db, scope, GOLDEN_ENTITIES, |entity_id| {
            integral_vector(entity_id, GOLDEN_DIMENSION)
        })
        .await;
        let (operation_id, _, _) = create_build(&db, scope, &definition, GOLDEN_ENTITIES - 1).await;
        let limits = limits_with_output_operations(2_048);
        let mut stepping = driver();
        let mut claim_sequence = 1;
        for _ in 0..3 {
            assert_eq!(
                drive_one(&db, &stepping, operation_id, &mut claim_sequence, limits).await,
                CommittedOperationStep::Progressed
            );
        }
        db.flush().await.expect("the first steps upload");
        let durable = read_operation(&db, scope, operation_id).await;

        store.hold();
        for _ in 0..3 {
            let step = tokio::time::timeout(
                Duration::from_secs(30),
                drive_one(&db, &stepping, operation_id, &mut claim_sequence, limits),
            )
            .await
            .expect("a progressed step does not wait for its WAL upload");
            assert_eq!(step, CommittedOperationStep::Progressed);
        }
        let lost = read_operation(&db, scope, operation_id).await;
        assert_ne!(lost.progress(), durable.progress());
        assert_eq!(
            retained_checkpoint(&stepping).map(|checkpoint| checkpoint.progress),
            Some(lost.progress().clone()),
            "the driver retains the session of the newest, lost step"
        );
        drop(db);

        let store = Arc::new(store.restarted());
        let db = open(&store).await.expect("lost-tail database reopens");
        assert_eq!(
            read_operation(&db, scope, operation_id).await,
            durable,
            "the build resumes from its last durable checkpoint"
        );
        if !keep_driver {
            stepping = driver();
        }
        loop {
            match drive_one(&db, &stepping, operation_id, &mut claim_sequence, limits).await {
                CommittedOperationStep::Progressed => {}
                CommittedOperationStep::Completed => break,
                stopped @ (CommittedOperationStep::Blocked
                | CommittedOperationStep::TransientFailure) => {
                    panic!("recovered build stopped at {stopped:?}")
                }
            }
        }
        let active = read_index(&db, scope, &definition).await;
        let IndexStateV2::Active {
            physical:
                PhysicalGeneration::Vector {
                    layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                    ..
                },
            ..
        } = active.state()
        else {
            panic!("recovered build is active and unpartitioned");
        };
        assert_golden(
            physical_digest(&db, scope, *physical_index_id).await,
            &format!("redone lost tail (driver kept: {keep_driver})"),
        );
        db.close().await.expect("lost-tail database closes");
    }
}

#[tokio::test]
async fn session_is_not_reused_after_another_driver_commits() {
    let first = driver();
    let second = driver();
    let mut build = GoldenBuild::start("vector-build-cache-stale-checkpoint").await;
    for _ in 0..3 {
        assert_eq!(build.step(&first).await, CommittedOperationStep::Progressed);
    }
    let stale = retained_checkpoint(&first).expect("first driver retains its session");

    // Another driver (a failover writer or a concurrent task) commits a step
    // the first driver's cache never observed.
    assert_eq!(
        build.step(&second).await,
        CommittedOperationStep::Progressed
    );
    assert_ne!(&stale.progress, build.operation().await.progress());
    assert_eq!(retained_checkpoint(&first), Some(stale));

    // Reusing the stale rows would relink against a graph missing the second
    // driver's step and diverge from the golden graph.
    assert_eq!(build.step(&first).await, CommittedOperationStep::Progressed);
    assert_eq!(
        retained_checkpoint(&first).map(|checkpoint| checkpoint.progress),
        Some(build.operation().await.progress().clone())
    );
    assert_golden(
        build.finish(&first).await,
        "stale checkpoint after another commit",
    );
}

/// Pins why a retained session may mirror a `Building` generation's rows.
///
/// Writes routed to a hidden build only enqueue operations for its
/// generation, and publication defers that generation without touching its
/// rows, its index record, or the build's progress. The next Scan step
/// therefore reuses the retained session, and the finished graph still
/// matches the golden graph built without the queued writes.
#[tokio::test]
async fn queued_writes_to_a_building_generation_leave_the_retained_session_sound() {
    use crate::encoding::v2::values::indexes::operation_queue;
    use crate::index_lifecycle::queue::{self, backlog, publication};

    let driver = driver();
    let mut build = GoldenBuild::start("vector-build-cache-queued-writes").await;
    assert_eq!(
        build.step(&driver).await,
        CommittedOperationStep::Progressed
    );
    let operation = build.operation().await;
    assert!(
        matches!(
            operation.progress(),
            IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
                VectorBuildStage::Scan(_)
            ))
        ),
        "the first committed step leaves the build scanning"
    );
    let checkpoint = retained_checkpoint(&driver).expect("the Scan step retains its session");
    let retained_bytes = retained_euclidean_bytes(&driver).expect("the session is retained");
    let record = read_index(&build.db, build.scope, &build.definition).await;
    let IndexStateV2::Building {
        physical:
            PhysicalGeneration::Vector {
                layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                ..
            },
        ..
    } = record.state()
    else {
        panic!("the golden build is hidden and unpartitioned");
    };
    let physical_index_id = *physical_index_id;
    let rows = physical_vector_rows(&build.db, build.scope, physical_index_id).await;
    assert!(!rows.is_empty(), "the Scan step wrote physical rows");

    // Enqueue a replacement of a scanned entity, a deletion, and a
    // replacement of an unscanned one, as foreground producers would. The
    // source rows stay unchanged, so the golden graph still applies.
    let target =
        queue::QueueTarget::new(build.scope, record.index_id(), record.state().generation());
    let replacement = |seed: u64| {
        Some(
            operation_queue::QueuedVectorReplacement::try_new(
                TextPartition::Unpartitioned,
                integral_vector(seed, GOLDEN_DIMENSION).into(),
            )
            .expect("fixture replacement is finite"),
        )
    };
    let operations = [
        (0, replacement(10_000)),
        (1, None),
        (GOLDEN_ENTITIES - 1, replacement(10_001)),
    ]
    .into_iter()
    .map(|(entity_id, replacement)| {
        operation_queue::QueuedOperation::new(
            operation_queue::QueuedOperationId::generate(),
            IndexEntity {
                kind: IndexElementKind::Node,
                id: IndexEntityId::new(entity_id),
            },
            operation_queue::QueuedPayload::Vector(operation_queue::QueuedVectorPayload {
                previous: Some(TextPartition::Unpartitioned),
                replacement,
            }),
        )
    })
    .collect::<Vec<_>>();
    // The row layout stages plain puts, so this raw database needs no queue
    // merge operator.
    let store = Arc::new(queue::storage::QueueStore::new(
        crate::config::QueueLayout::Rows,
        1 << 20,
        1 << 20,
        crate::index_lifecycle::queue::resolutions::ResolutionBudget::default(),
    ));
    let transaction = build
        .db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("enqueue transaction opens");
    let mut changes = queue::shared::QueueChanges::default();
    store
        .stage_enqueue(
            &transaction,
            &mut changes,
            target,
            operation_queue::QueueOperand::enqueue(&operations).expect("fixture operand encodes"),
            &operations,
        )
        .expect("fixture operations stage");
    crate::transaction::applied::commit(transaction, store.shared().begin_commit(changes))
        .await
        .expect("fixture operations commit");

    let publisher = publication::QueuePublisher::new(
        Arc::new(build.db.clone()),
        backlog::IndexOperationBacklog::new(
            backlog::BacklogLimits {
                max_retained_bytes: u64::MAX,
                max_members: u64::MAX,
            },
            crate::index_lifecycle::worker::IndexWorkerWakeHandle::default(),
        ),
        Arc::clone(&store),
        Arc::clone(&driver.scope_gates),
        publication::VectorPublicationResources {
            cache_registry: Arc::clone(&driver.cache_registry),
            simhasher_registry: Arc::clone(&driver.simhasher_registry),
            batch_reads: driver.batch_reads,
            planning_cache: driver.build_cache(),
            presearch_workers: None,
        },
        limits_with_output_operations(2_048),
        publication::TextPublicationResources {
            object_store: Arc::new(InMemory::new()),
            database: "vector-build-cache-queued-writes".to_string(),
            limits: SearchIndexBackfillLimits::default().active_text_mutation(),
            pending_analyses: Arc::new(crate::search::text::pending::PendingTextAnalyses::new(
                NonZeroU64::MIN,
            )),
        },
    );
    // A publication session left for the target is forgotten by deferral,
    // while the build's own session stays.
    retain_marked_publication(
        &driver.build_cache,
        &driver.scope_gates,
        publication_checkpoint(target),
        PublicationBacklog::Pending,
    )
    .await;
    assert_eq!(
        publisher
            .publish_once(target)
            .await
            .expect("publication classifies the hidden generation"),
        publication::PublicationOutcome::Deferred
    );
    assert!(driver.build_cache.retained_publication(target).is_none());
    assert_eq!(
        store
            .read(&build.db, target)
            .await
            .expect("the queue reads")
            .expect("the deferred operations stay queued")
            .operations()
            .cloned()
            .collect::<Vec<_>>(),
        operations,
        "deferral acknowledges nothing"
    );
    assert_eq!(
        physical_vector_rows(&build.db, build.scope, physical_index_id).await,
        rows,
        "deferral leaves every physical row byte-identical"
    );
    assert_eq!(retained_checkpoint(&driver), Some(checkpoint.clone()));

    // The next Scan step checks out exactly the checkpoint it resumes from, so
    // an unchanged operation and index record make that checkout a hit.
    let operation = build.operation().await;
    let record = read_index(&build.db, build.scope, &build.definition).await;
    let resumed = VectorBuildCheckpoint::new(&operation, &record, operation.progress().clone());
    assert_eq!(resumed, checkpoint);
    let session = driver
        .build_cache
        .checkout::<vector::distance::Euclidean>(&resumed)
        .await;
    assert_eq!(
        session.retained_bytes().expect("the session is measurable"),
        retained_bytes,
        "the checkout returns the retained session, not a fresh one"
    );
    driver
        .build_cache
        .after_commit(
            build.operation_id,
            CommittedOperationStep::Progressed,
            committed_checkout(&resumed, session),
        )
        .await;
    assert_eq!(
        build.step(&driver).await,
        CommittedOperationStep::Progressed
    );
    assert_golden(
        build.finish(&driver).await,
        "queued writes deferred during the build",
    );
}

#[tokio::test]
async fn blocked_and_aborted_builds_release_their_retained_session() {
    let driver = driver();
    let mut build = GoldenBuild::start("vector-build-cache-blocked").await;
    assert_eq!(
        build.step(&driver).await,
        CommittedOperationStep::Progressed
    );
    assert!(retained_checkpoint(&driver).is_some());
    let tiny_output = SearchIndexBatchLimits::try_new(
        NonZeroUsize::MIN,
        NonZeroU64::new(1024 * 1024).expect("input limit is positive"),
        NonZeroU64::MIN,
        NonZeroU64::MIN,
        NonZeroU64::MIN,
    )
    .expect("tiny output policy validates");
    assert_eq!(
        drive_one(
            &build.db,
            &driver,
            build.operation_id,
            &mut build.claim_sequence,
            tiny_output,
        )
        .await,
        CommittedOperationStep::Blocked
    );
    assert!(retained_checkpoint(&driver).is_none());
    build
        .db
        .close()
        .await
        .expect("blocked build database closes");

    let mut build = GoldenBuild::start("vector-build-cache-aborted").await;
    assert_eq!(
        build.step(&driver).await,
        CommittedOperationStep::Progressed
    );
    assert!(retained_checkpoint(&driver).is_some());
    let receipt = drop_index_operation(&build.db, build.scope, &build.definition)
        .await
        .expect("building vector converts to abort cleanup");
    assert!(matches!(
        receipt,
        IndexDdlReceipt::ExistingOperation { operation_id } if operation_id == build.operation_id
    ));
    assert_eq!(
        build.step(&driver).await,
        CommittedOperationStep::Progressed
    );
    assert!(
        retained_checkpoint(&driver).is_none(),
        "a committed cleanup step forgets its build session"
    );
    assert_eq!(
        drive_to_terminal(
            &build.db,
            &driver,
            build.operation_id,
            &mut build.claim_sequence
        )
        .await,
        CommittedOperationStep::Completed
    );
    assert!(retained_checkpoint(&driver).is_none());
    build
        .db
        .close()
        .await
        .expect("aborted build database closes");
}

#[tokio::test]
async fn build_cache_reuses_only_the_exact_committed_checkpoint() {
    type Euclidean = vector::distance::Euclidean;
    let db = test_db("vector-build-cache-checkpoints").await;
    let scope = DataScope::LegacyUnscoped;
    seed_sources(&db, scope, 2, |entity_id| integral_vector(entity_id, 3)).await;
    let first_definition = vector_definition(3, VectorDistanceMetric::Euclidean);
    let second_runtime = VectorIndexDefinition::new_node(
        "Document",
        "other_embedding",
        3,
        VectorDistanceMetric::Euclidean,
    )
    .expect("second vector definition validates");
    let second_definition = ValidatedDynamicIndexDefinition::Vector(
        ValidatedVectorIndexDefinition::try_from_runtime(&second_runtime)
            .expect("second V2 vector definition validates"),
    );
    let (first_id, _, _) = create_build(&db, scope, &first_definition, 1).await;
    let (second_id, _, _) = create_build(&db, scope, &second_definition, 1).await;
    let first = read_operation(&db, scope, first_id).await;
    let second = read_operation(&db, scope, second_id).await;
    let first_record = read_index(&db, scope, &first_definition).await;
    let second_record = read_index(&db, scope, &second_definition).await;
    let checkpoint = VectorBuildCheckpoint::new(&first, &first_record, first.progress().clone());
    let other_operation =
        VectorBuildCheckpoint::new(&second, &second_record, second.progress().clone());
    let mut advanced = checkpoint.clone();
    advanced.progress = IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
        VectorBuildStage::Scan(SourceScanProgress {
            inclusive_upper_bound: source_cursor(scope, 1),
            cursor: Some(source_cursor(scope, 1)),
            counters: OperationCounters::default(),
        }),
    ));
    assert_ne!(advanced.progress, checkpoint.progress);

    const BUDGET: u64 = 1 << 20;
    const MARKED: usize = 3;
    let cache = VectorBuildCache::new(NonZeroU64::new(BUDGET).expect("budget is positive"));
    let marked = |checkpoint: &VectorBuildCheckpoint| {
        committed_session(
            &cache,
            checkpoint,
            VectorBuildSession::<Euclidean>::with_test_simhashes(
                NonZeroU64::new(BUDGET).expect("marker budget is positive"),
                u64::try_from(MARKED).expect("marker count fits u64"),
            ),
        )
    };

    assert_eq!(
        checked_out_simhashes::<Euclidean>(&cache, &checkpoint).await,
        0,
        "an empty cache yields a fresh session"
    );
    for committed in [
        CommittedOperationStep::Blocked,
        CommittedOperationStep::Completed,
        CommittedOperationStep::TransientFailure,
    ] {
        cache
            .after_commit(first_id, committed, marked(&checkpoint))
            .await;
        assert!(
            retained_checkpoints(&cache).is_empty(),
            "{committed:?} retains nothing"
        );
    }

    cache
        .after_commit(
            first_id,
            CommittedOperationStep::Progressed,
            marked(&checkpoint),
        )
        .await;
    assert_eq!(
        checked_out_simhashes::<Euclidean>(&cache, &checkpoint).await,
        MARKED,
        "the exact checkpoint is reused"
    );
    assert!(
        retained_checkpoints(&cache).is_empty(),
        "checkout moves the session out"
    );

    cache
        .after_commit(
            first_id,
            CommittedOperationStep::Progressed,
            marked(&checkpoint),
        )
        .await;
    assert_eq!(
        checked_out_simhashes::<vector::distance::Cosine>(&cache, &checkpoint).await,
        0,
        "a session of another metric is never reused"
    );

    cache
        .after_commit(
            first_id,
            CommittedOperationStep::Progressed,
            marked(&checkpoint),
        )
        .await;
    assert_eq!(
        checked_out_simhashes::<Euclidean>(&cache, &other_operation).await,
        0
    );
    assert_eq!(
        retained_checkpoints(&cache),
        vec![checkpoint.clone()],
        "another operation's step leaves the session in place"
    );
    cache
        .after_commit(second_id, CommittedOperationStep::Progressed, None)
        .await;
    assert_eq!(retained_checkpoints(&cache), vec![checkpoint.clone()]);

    assert_eq!(
        checked_out_simhashes::<Euclidean>(&cache, &advanced).await,
        0,
        "a stale checkpoint is dropped"
    );
    assert!(retained_checkpoints(&cache).is_empty());

    cache
        .after_commit(
            first_id,
            CommittedOperationStep::Progressed,
            marked(&checkpoint),
        )
        .await;
    cache
        .after_commit(first_id, CommittedOperationStep::Progressed, None)
        .await;
    assert!(
        retained_checkpoints(&cache).is_empty(),
        "a committed step of the same operation without state forgets it"
    );

    cache
        .after_commit(
            first_id,
            CommittedOperationStep::Progressed,
            marked(&checkpoint),
        )
        .await;
    cache
        .after_commit(
            second_id,
            CommittedOperationStep::Progressed,
            marked(&other_operation),
        )
        .await;
    assert_eq!(
        retained_checkpoints(&cache),
        vec![checkpoint.clone(), other_operation.clone()],
        "another operation's commit keeps this operation's session"
    );
    assert_eq!(
        checked_out_simhashes::<Euclidean>(&cache, &checkpoint).await,
        MARKED
    );
    assert_eq!(
        checked_out_simhashes::<Euclidean>(&cache, &other_operation).await,
        MARKED
    );
    db.close().await.expect("checkpoint database closes");
}

/// Checks out `checkpoint`'s session and returns the SimHashes it retains.
async fn checked_out_simhashes<D: Distance>(
    cache: &VectorBuildCache,
    checkpoint: &VectorBuildCheckpoint,
) -> usize {
    cache.checkout::<D>(checkpoint).await.simhash_count()
}

/// Returns the build checkpoints a cache retains, least recently committed first.
fn retained_checkpoints(cache: &VectorBuildCache) -> Vec<VectorBuildCheckpoint> {
    cache
        .retained
        .try_lock()
        .expect("no commit is trimming the retained sessions")
        .iter()
        .filter_map(|retained| retained.build_checkpoint().cloned())
        .collect()
}

/// Offers `session` under a lease of `cache` as the committed state of a
/// progressed step at `checkpoint`.
fn committed_session(
    cache: &VectorBuildCache,
    checkpoint: &VectorBuildCheckpoint,
    session: VectorBuildSession<vector::distance::Euclidean>,
) -> Option<CommittedStepState> {
    Some(CommittedStepState::VectorBuild(Box::new(
        OfferedVectorBuild::for_tests(
            cache,
            VectorPlanningCheckpoint::Build(checkpoint.clone()),
            session,
        ),
    )))
}

/// Offers a checked-out `session` as the committed state of a progressed
/// step at `checkpoint`, as a Scan step does.
fn committed_checkout(
    checkpoint: &VectorBuildCheckpoint,
    session: CheckedOutSession<vector::distance::Euclidean>,
) -> Option<CommittedStepState> {
    let offered = session
        .into_offer(VectorPlanningCheckpoint::Build(checkpoint.clone()))
        .expect("a clean session is offered");
    Some(CommittedStepState::VectorBuild(Box::new(offered)))
}

/// Input allowance publication checkouts in these tests plan with.
const PUBLICATION_ALLOWANCE: NonZeroU64 = NonZeroU64::new(1 << 20).expect("positive");

/// Returns a checkpoint of `checkpoint`'s shape for a new operation.
fn another_operation(checkpoint: &VectorBuildCheckpoint) -> VectorBuildCheckpoint {
    VectorBuildCheckpoint {
        operation_id: IndexOperationId::new_v4(),
        ..checkpoint.clone()
    }
}

/// SimHashes that mark a retained publication session in checkout tests.
const MARKED_PUBLICATION: usize = 3;

/// Returns the first commit of `target` at the initial record revision.
fn publication_checkpoint(target: QueueTarget) -> VectorPublicationCheckpoint {
    VectorPublicationCheckpoint {
        target,
        index_record_revision: crate::index_lifecycle::IndexRevision::initial(),
        commit: NonZeroU64::MIN,
    }
}

/// Retains a marked Euclidean publication session committed at `checkpoint`
/// with `backlog` left.
async fn retain_marked_publication(
    cache: &VectorBuildCache,
    gates: &IndexScopeGates,
    checkpoint: VectorPublicationCheckpoint,
    backlog: PublicationBacklog,
) {
    let permit = gates.publication_permit(checkpoint.target).await;
    let mut session = cache
        .checkout_publication::<vector::distance::Euclidean>(&permit, None, PUBLICATION_ALLOWANCE)
        .await;
    *session = VectorBuildSession::with_test_simhashes(
        NonZeroU64::new(1 << 20).expect("positive"),
        u64::try_from(MARKED_PUBLICATION).expect("marker count fits u64"),
    );
    cache
        .retain_publication(
            &permit,
            OfferedVectorBuild::publication(checkpoint, session)
                .expect("a clean session is offered for retention"),
            backlog,
        )
        .await;
}

/// Checks `target`'s session out for `reuse` and reports whether it was the
/// marked retained one.
async fn reuses_marked_publication<D: Distance>(
    cache: &VectorBuildCache,
    gates: &IndexScopeGates,
    target: QueueTarget,
    reuse: Option<VectorPublicationCheckpoint>,
) -> bool {
    let permit = gates.publication_permit(target).await;
    cache
        .checkout_publication::<D>(&permit, reuse.as_ref(), PUBLICATION_ALLOWANCE)
        .await
        .simhash_count()
        == MARKED_PUBLICATION
}

/// Releasing what a driver holds, as a stopped worker does, drops the
/// planning sessions its cache retains.
#[tokio::test]
async fn a_released_driver_retains_no_planning_session() {
    let gates = IndexScopeGates::default();
    let driver = VectorIndexDriver::new(
        Arc::new(IndexScopeGates::default()),
        Arc::new(vector::VectorCacheRegistry::default()),
        Arc::new(vector::SimHasherRegistry::default()),
    );
    let cache = driver.build_cache();
    let target = QueueTarget::new(
        DataScope::LegacyUnscoped,
        IndexId::new(7).expect("fixture index id"),
        IndexGenerationId::initial(),
    );
    let committed = publication_checkpoint(target);
    retain_marked_publication(&cache, &gates, committed, PublicationBacklog::Pending).await;
    assert_eq!(cache.retained_publication(target), Some(committed));

    driver.release_held_work().await;
    assert!(cache.retained_publication(target).is_none());
}

/// A publication session is reused only at the exact target, record
/// revision, and commit it was retained at. Any checkout of its target takes
/// it out, so a stale session never survives an attempt.
#[tokio::test]
async fn publication_sessions_are_reused_only_at_their_exact_commit() {
    type Euclidean = vector::distance::Euclidean;
    let cache = VectorBuildCache::new(NonZeroU64::new(1 << 20).expect("positive"));
    let gates = IndexScopeGates::default();
    let target = QueueTarget::new(
        DataScope::LegacyUnscoped,
        IndexId::new(7).expect("fixture index id"),
        IndexGenerationId::initial(),
    );
    let other = QueueTarget::new(
        DataScope::LegacyUnscoped,
        IndexId::new(8).expect("fixture index id"),
        IndexGenerationId::initial(),
    );
    let committed = publication_checkpoint(target);

    retain_marked_publication(&cache, &gates, committed, PublicationBacklog::Pending).await;
    assert_eq!(cache.retained_publication(target), Some(committed));
    assert!(reuses_marked_publication::<Euclidean>(&cache, &gates, target, Some(committed)).await);
    assert!(
        !reuses_marked_publication::<Euclidean>(&cache, &gates, target, Some(committed)).await,
        "the checkout took the session out"
    );

    let later = VectorPublicationCheckpoint {
        commit: committed.commit.saturating_add(1),
        ..committed
    };
    let revised = VectorPublicationCheckpoint {
        index_record_revision: committed
            .index_record_revision
            .checked_next()
            .expect("revision"),
        ..committed
    };
    for reuse in [Some(later), Some(revised), None] {
        retain_marked_publication(&cache, &gates, committed, PublicationBacklog::Pending).await;
        assert!(
            !reuses_marked_publication::<Euclidean>(&cache, &gates, target, reuse).await,
            "{reuse:?} is not the retained commit"
        );
        assert!(
            cache.retained_publication(target).is_none(),
            "a mismatched checkout drops the stale session"
        );
    }

    // Another target's checkout and forgetting leave the session in place.
    retain_marked_publication(&cache, &gates, committed, PublicationBacklog::Pending).await;
    assert!(!reuses_marked_publication::<Euclidean>(&cache, &gates, other, None).await);
    cache.forget_publication(other).await;
    assert_eq!(cache.retained_publication(target), Some(committed));
    cache.forget_publication(target).await;
    assert!(cache.retained_publication(target).is_none());

    // A stopped worker forgets every session, pending and drained alike.
    let other_committed = publication_checkpoint(other);
    retain_marked_publication(&cache, &gates, committed, PublicationBacklog::Pending).await;
    retain_marked_publication(&cache, &gates, other_committed, PublicationBacklog::Drained).await;
    assert_eq!(cache.retained_publication(target), Some(committed));
    assert_eq!(cache.retained_publication(other), Some(other_committed));
    cache.forget_all().await;
    assert!(cache.retained_publication(target).is_none());
    assert!(cache.retained_publication(other).is_none());

    // A session of another metric is never reused.
    retain_marked_publication(&cache, &gates, committed, PublicationBacklog::Pending).await;
    assert!(
        !reuses_marked_publication::<vector::distance::Cosine>(
            &cache,
            &gates,
            target,
            Some(committed)
        )
        .await
    );
    assert!(cache.retained_publication(target).is_none());
}

#[tokio::test]
#[should_panic(expected = "a publication checks out only its permitted target's session")]
async fn a_publication_checks_out_only_its_permitted_target() {
    let cache = VectorBuildCache::new(NonZeroU64::new(1 << 20).expect("positive"));
    let gates = IndexScopeGates::default();
    let target = QueueTarget::new(
        DataScope::LegacyUnscoped,
        IndexId::new(7).expect("fixture index id"),
        IndexGenerationId::initial(),
    );
    let other = QueueTarget::new(
        DataScope::LegacyUnscoped,
        IndexId::new(8).expect("fixture index id"),
        IndexGenerationId::initial(),
    );
    let permit = gates.publication_permit(other).await;
    drop(
        cache
            .checkout_publication::<vector::distance::Euclidean>(
                &permit,
                Some(&publication_checkpoint(target)),
                PUBLICATION_ALLOWANCE,
            )
            .await,
    );
}

#[tokio::test]
async fn retained_sessions_share_the_budget_max_min_fairly() {
    type Euclidean = vector::distance::Euclidean;
    let build = GoldenBuild::start("vector-build-cache-shared-budget").await;
    let record = read_index(&build.db, build.scope, &build.definition).await;
    let operation = build.operation().await;
    let first = VectorBuildCheckpoint::new(&operation, &record, operation.progress().clone());
    let second = another_operation(&first);
    let third = another_operation(&first);
    let per_simhash = 104 + core::mem::size_of::<u64>();
    let namespace = 4_096;
    let session = |simhashes| {
        VectorBuildSession::<Euclidean>::with_test_simhashes(
            NonZeroU64::new(1 << 20).expect("session budget is positive"),
            simhashes,
        )
    };
    assert_eq!(
        session(400)
            .retained_bytes()
            .expect("the fixture session is measurable"),
        namespace + 400 * per_simhash
    );
    const BUDGET: usize = 64 * 1024;
    let cache = VectorBuildCache::new(
        NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive"),
    );
    let sizes = || {
        cache
            .retained
            .try_lock()
            .expect("no commit is trimming the retained sessions")
            .iter()
            .map(|retained| retained.session.retained_bytes())
            .collect::<Vec<_>>()
    };

    // One session within the budget is kept whole.
    cache
        .after_commit(
            first.operation_id,
            CommittedOperationStep::Progressed,
            committed_session(&cache, &first, session(400)),
        )
        .await;
    assert_eq!(sizes(), vec![namespace + 400 * per_simhash]);

    // Two large sessions shrink to equal halves instead of one evicting the other.
    cache
        .after_commit(
            second.operation_id,
            CommittedOperationStep::Progressed,
            committed_session(&cache, &second, session(400)),
        )
        .await;
    for size in sizes() {
        assert!(
            (BUDGET / 2 - per_simhash..=BUDGET / 2).contains(&size),
            "{size}"
        );
    }

    // A session under its fair share keeps every entry; the others split the rest.
    let small = namespace + 10 * per_simhash;
    cache
        .after_commit(
            third.operation_id,
            CommittedOperationStep::Progressed,
            committed_session(&cache, &third, session(10)),
        )
        .await;
    let cap = (BUDGET - small) / 2;
    let shared = sizes();
    assert_eq!(shared[2], small);
    for size in &shared[..2] {
        assert!((cap - per_simhash..=cap).contains(size), "{size}");
    }
    assert!(shared.iter().sum::<usize>() <= BUDGET);
    assert_eq!(
        retained_checkpoints(&cache),
        vec![first.clone(), second.clone(), third.clone()]
    );
    build
        .db
        .close()
        .await
        .expect("shared budget database closes");
}

#[tokio::test]
async fn retained_sessions_are_bounded_per_operation_and_in_count() {
    type Euclidean = vector::distance::Euclidean;
    let build = GoldenBuild::start("vector-build-cache-count-bound").await;
    let record = read_index(&build.db, build.scope, &build.definition).await;
    let operation = build.operation().await;
    let first = VectorBuildCheckpoint::new(&operation, &record, operation.progress().clone());
    let cache = VectorBuildCache::new(NonZeroU64::new(1 << 20).expect("budget is positive"));
    let empty = || VectorBuildSession::<Euclidean>::new(NonZeroU64::MIN);
    let checkpoints = core::iter::once(first.clone())
        .chain((0..MAX_RETAINED_VECTOR_BUILDS).map(|_| another_operation(&first)))
        .collect::<Vec<_>>();

    // A newer commit of the same operation replaces its session in place.
    for _ in 0..2 {
        cache
            .after_commit(
                first.operation_id,
                CommittedOperationStep::Progressed,
                committed_session(&cache, &first, empty()),
            )
            .await;
    }
    assert_eq!(retained_checkpoints(&cache), vec![first.clone()]);

    for checkpoint in &checkpoints[1..] {
        cache
            .after_commit(
                checkpoint.operation_id,
                CommittedOperationStep::Progressed,
                committed_session(&cache, checkpoint, empty()),
            )
            .await;
    }
    assert_eq!(
        retained_checkpoints(&cache),
        checkpoints[1..].to_vec(),
        "the least recently committed session is evicted beyond the count bound"
    );
    build.db.close().await.expect("count bound database closes");
}

#[tokio::test]
async fn interleaved_builds_each_keep_their_own_retained_session() {
    let driver = driver();
    let mut first = GoldenBuild::start("vector-build-cache-interleaved-first").await;
    let mut second = GoldenBuild::start("vector-build-cache-interleaved-second").await;
    for _ in 0..3 {
        for build in [&mut first, &mut second] {
            assert_eq!(
                build.step(&driver).await,
                CommittedOperationStep::Progressed
            );
        }
        for build in [&first, &second] {
            assert_eq!(
                retained_checkpoint_for(&driver, build.operation_id)
                    .map(|checkpoint| checkpoint.progress),
                Some(build.operation().await.progress().clone()),
                "each build retains the checkpoint its next step starts from"
            );
        }
    }
    assert_golden(first.finish(&driver).await, "first interleaved build");
    assert_golden(second.finish(&driver).await, "second interleaved build");
    assert!(driver
        .build_cache
        .retained
        .try_lock()
        .expect("no commit is trimming the retained sessions")
        .iter()
        .next()
        .is_none());
}

/// Summarizes each retained golden session, least recently committed first.
///
/// Yields the operation, the bytes the session charges, the budget it was
/// last checked out with, and the entries it evicted since that checkout.
fn retained_summaries(driver: &VectorIndexDriver) -> Vec<(IndexOperationId, usize, usize, u64)> {
    driver
        .build_cache
        .retained
        .try_lock()
        .expect("no commit is trimming the retained sessions")
        .iter()
        .map(|retained| {
            let RetainedSession::Euclidean(session) = &retained.session else {
                unreachable!("golden builds retain Euclidean sessions");
            };
            let stats = session.stats();
            (
                retained
                    .build_checkpoint()
                    .expect("golden builds retain build sessions")
                    .operation_id,
                retained.session.retained_bytes(),
                session.max_payload_bytes(),
                stats.item_evictions() + stats.neighbor_evictions() + stats.simhash_evictions(),
            )
        })
        .collect()
}

#[tokio::test]
async fn interleaved_builds_step_within_their_max_min_shares() {
    const BUDGET: usize = 24 * 1024;
    // A trimmed session can end up to one evicted entry under its cap.
    const ENTRY_SLACK: usize = 1024;
    let driver = driver().with_build_cache_bytes(
        NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive"),
    );
    let mut first = GoldenBuild::start("vector-build-cache-shares-first").await;
    let mut second = GoldenBuild::start("vector-build-cache-shares-second").await;
    let mut evicted = false;
    for _ in 0..3 {
        for build in [&mut first, &mut second] {
            let operation_id = build.operation_id;
            let others = |summaries: &[(IndexOperationId, usize, usize, u64)]| {
                summaries
                    .iter()
                    .filter(|(other, ..)| *other != operation_id)
                    .map(|(_, bytes, ..)| *bytes)
                    .collect::<Vec<_>>()
            };
            let others_before = others(&retained_summaries(&driver));
            let share = max_min_cap(
                BUDGET,
                others_before
                    .iter()
                    .copied()
                    .chain(core::iter::once(usize::MAX)),
            )
            .expect("an unbounded demand exceeds a bounded budget");

            assert_eq!(
                build.step(&driver).await,
                CommittedOperationStep::Progressed
            );
            let after = retained_summaries(&driver);
            let &(_, own_after, own_budget, own_evictions) = after
                .iter()
                .find(|(other, ..)| *other == operation_id)
                .expect("a progressed scan step retains its session");
            evicted |= own_evictions > 0;
            assert_eq!(
                own_budget, share,
                "a checked-out session is bound to its max-min share"
            );
            assert!(
                own_after <= share,
                "per-entity eviction keeps the step within its share"
            );
            // The checkout trims each other session to the share, and the
            // commit of a step within its share trims nothing more.
            for (before, after) in others_before.iter().zip(others(&after)) {
                assert!(
                    after <= *before && after + ENTRY_SLACK >= (*before).min(share),
                    "{before} -> {after} beside a share of {share}"
                );
            }
            assert!(after.iter().map(|(_, bytes, ..)| bytes).sum::<usize>() <= BUDGET);
        }
    }
    assert!(evicted, "the budget binds, so the shares matter");
    assert_golden(first.finish(&driver).await, "first shared-budget build");
    assert_golden(second.finish(&driver).await, "second shared-budget build");
}

/// Bytes a session of `simhashes` fixture SimHashes charges: its namespace
/// plus one SimHash entry each.
const fn simhash_session_bytes(simhashes: usize) -> usize {
    4_096 + simhashes * (104 + core::mem::size_of::<u64>())
}

/// Offers a session of `simhashes` fixture SimHashes, created under
/// `budget`, as a progressed step's committed state. The session records the
/// threads shrinking it through `shrunk_on`, a seam recording them.
fn committed_recording<D: Distance>(
    cache: &VectorBuildCache,
    checkpoint: &VectorBuildCheckpoint,
    budget: u64,
    simhashes: u64,
    shrunk_on: &vector::seam::VectorSeam,
) -> Option<CommittedStepState> {
    let session = VectorBuildSession::<D>::with_test_simhashes(
        NonZeroU64::new(budget).expect("session budget is positive"),
        simhashes,
    )
    .observed_by(shrunk_on.clone());
    Some(CommittedStepState::VectorBuild(Box::new(
        OfferedVectorBuild::for_tests(
            cache,
            VectorPlanningCheckpoint::Build(checkpoint.clone()),
            session,
        ),
    )))
}

#[tokio::test]
async fn commits_trim_retained_sessions_off_the_executor_thread() {
    type Cosine = vector::distance::Cosine;
    type Euclidean = vector::distance::Euclidean;
    const BUDGET: usize = 64 * 1024;
    let build = GoldenBuild::start("vector-build-cache-trim-thread").await;
    let record = read_index(&build.db, build.scope, &build.definition).await;
    let operation = build.operation().await;
    let first = VectorBuildCheckpoint::new(&operation, &record, operation.progress().clone());
    let second = another_operation(&first);
    let cache = VectorBuildCache::new(
        NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive"),
    );
    let shrunk_on = vector::seam::VectorSeam::armed();
    shrunk_on.record_shrink_threads();
    // 440 SimHashes charge over half the budget and under all of it. The
    // session's own budget is far larger, so only the cache's limits bind.
    let session = |checkpoint: &VectorBuildCheckpoint| {
        committed_recording::<Cosine>(&cache, checkpoint, 1 << 40, 440, &shrunk_on)
    };
    let sizes = || {
        cache
            .retained
            .try_lock()
            .expect("the trim released the retained sessions")
            .iter()
            .map(|retained| retained.session.retained_bytes())
            .collect::<Vec<_>>()
    };
    assert!((BUDGET / 2 + 1..=BUDGET).contains(&simhash_session_bytes(440)));

    cache
        .after_commit(
            first.operation_id,
            CommittedOperationStep::Progressed,
            session(&first),
        )
        .await;
    assert!(
        shrunk_on.shrink_threads().is_empty(),
        "sessions that fit the budget are not trimmed"
    );
    cache
        .after_commit(
            second.operation_id,
            CommittedOperationStep::Progressed,
            session(&second),
        )
        .await;
    let executor = std::thread::current().id();
    let threads = shrunk_on.shrink_threads();
    assert_eq!(threads.len(), 2, "both sessions over their share shrink");
    assert!(
        threads.iter().all(|thread| *thread != executor),
        "trimming never runs on the executor thread"
    );
    // Half the budget holds exactly 256 SimHashes beside the namespace.
    assert_eq!(simhash_session_bytes(256), BUDGET / 2);
    assert_eq!(sizes(), vec![BUDGET / 2, BUDGET / 2]);

    // A checkout is bound to its max-min share beside the retained and the
    // other checked-out sessions, and trims the retained ones to it: a third
    // of the budget holds 158 SimHashes.
    assert_eq!(
        cache
            .checkout::<Euclidean>(&another_operation(&first))
            .await
            .max_payload_bytes(),
        BUDGET / 3,
        "a third build splits the budget three ways"
    );
    assert!(
        (BUDGET / 3 - 111..=BUDGET / 3).contains(&simhash_session_bytes(158)),
        "the largest session within a third of the budget"
    );
    assert_eq!(
        sizes(),
        vec![simhash_session_bytes(158), simhash_session_bytes(158)]
    );
    let threads = shrunk_on.shrink_threads();
    assert_eq!(
        threads.len(),
        4,
        "the checkout trims both retained sessions"
    );
    assert!(
        threads.iter().all(|thread| *thread != executor),
        "trimming never runs on the executor thread"
    );

    // The third session was released, so `first` takes what `second` leaves.
    // Its retained session is a cosine one, which a Euclidean step cannot
    // plan with: the checkout takes it out and returns a fresh session.
    let fresh = cache.checkout::<Euclidean>(&first).await;
    assert_eq!(
        (fresh.simhash_count(), fresh.max_payload_bytes()),
        (0, BUDGET - simhash_session_bytes(158)),
        "a session of another distance kernel is never reused"
    );
    assert_eq!(sizes(), vec![simhash_session_bytes(158)]);
    let other = cache.checkout::<Euclidean>(&second).await;
    assert_eq!(
        (other.simhash_count(), other.max_payload_bytes()),
        (0, BUDGET / 2),
        "checked-out sessions split the budget"
    );
    drop((fresh, other));
    assert_eq!(
        cache
            .checkout_fresh::<Euclidean>()
            .await
            .max_payload_bytes(),
        BUDGET,
        "the only session is bound to the whole budget"
    );
    build.db.close().await.expect("trim thread database closes");
}

#[tokio::test]
async fn checkouts_evict_class_cap_excess_off_the_executor_thread() {
    type Euclidean = vector::distance::Euclidean;
    const BUDGET: usize = 64 * 1024;
    let build = GoldenBuild::start("vector-build-cache-checkout-thread").await;
    let record = read_index(&build.db, build.scope, &build.definition).await;
    let operation = build.operation().await;
    let first = VectorBuildCheckpoint::new(&operation, &record, operation.progress().clone());
    let second = another_operation(&first);
    let cache = VectorBuildCache::new(
        NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive"),
    );
    let shrunk_on = vector::seam::VectorSeam::armed();
    shrunk_on.record_shrink_threads();

    // Under the whole budget `first` holds its cap of 64 SimHashes in about a
    // sixth of the bytes, and `second` retains most of the rest: both fit, so
    // no commit trims.
    let whole = u64::try_from(BUDGET).expect("budget fits u64");
    for (checkpoint, budget, simhashes) in [(&first, whole, 64), (&second, 1 << 40, 440)] {
        cache
            .after_commit(
                checkpoint.operation_id,
                CommittedOperationStep::Progressed,
                committed_recording::<Euclidean>(&cache, checkpoint, budget, simhashes, &shrunk_on),
            )
            .await;
    }
    assert!(shrunk_on.shrink_threads().is_empty());

    // Its share halves beside `second`, which the checkout trims to that
    // share, and caps it at 32 SimHashes: its bytes still fit, its entries do
    // not, and checkout evicts them off the executor.
    let reused = cache.checkout::<Euclidean>(&first).await;
    assert_eq!(
        (reused.simhash_count(), reused.max_payload_bytes()),
        (32, BUDGET / 2)
    );
    let threads = shrunk_on.shrink_threads();
    assert_eq!(
        threads.len(),
        2,
        "checkout trims `second` and evicts the class-cap excess"
    );
    assert!(
        threads
            .iter()
            .all(|thread| *thread != std::thread::current().id()),
        "checkout never evicts on the executor thread"
    );

    // A reused session within its rebound limits is returned untouched.
    cache
        .after_commit(
            first.operation_id,
            CommittedOperationStep::Progressed,
            committed_checkout(&first, reused),
        )
        .await;
    assert_eq!(
        cache.checkout::<Euclidean>(&first).await.simhash_count(),
        32
    );
    assert_eq!(shrunk_on.shrink_threads().len(), 2);
    build
        .db
        .close()
        .await
        .expect("checkout thread database closes");
}

#[tokio::test]
async fn reused_sessions_are_checked_out_within_their_rebound_class_caps() {
    type Euclidean = vector::distance::Euclidean;
    const BUDGET: usize = 64 * 1024;
    let build = GoldenBuild::start("vector-build-cache-rebound-class-caps").await;
    let record = read_index(&build.db, build.scope, &build.definition).await;
    let operation = build.operation().await;
    let first = VectorBuildCheckpoint::new(&operation, &record, operation.progress().clone());
    let second = another_operation(&first);
    let cache = VectorBuildCache::new(
        NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive"),
    );
    let simhashes = |budget: usize, simhashes| {
        VectorBuildSession::<Euclidean>::with_test_simhashes(
            NonZeroU64::new(u64::try_from(budget).expect("budget fits u64")).expect("positive"),
            simhashes,
        )
    };

    // Under the whole budget `first` holds its cap of 64 SimHashes in about a
    // sixth of the bytes, and `second` retains most of the rest. Both fit, so
    // the commits trim nothing.
    let dense = simhashes(BUDGET, 64);
    assert!(!dense.exceeds_limits());
    let dense_bytes = dense
        .retained_bytes()
        .expect("the fixture session is measurable");
    let large = simhashes(1 << 40, 440);
    let large_bytes = large
        .retained_bytes()
        .expect("the fixture session is measurable");
    assert!(dense_bytes + large_bytes <= BUDGET);
    for (checkpoint, session) in [(&first, dense), (&second, large)] {
        cache
            .after_commit(
                checkpoint.operation_id,
                CommittedOperationStep::Progressed,
                committed_session(&cache, checkpoint, session),
            )
            .await;
    }

    // Beside `second`, `first` is rebound to half the budget: its bytes fit,
    // but its SimHash cap halves to 32.
    let mut reused = cache.checkout::<Euclidean>(&first).await;
    assert_eq!(reused.max_payload_bytes(), BUDGET / 2);
    assert!(dense_bytes <= BUDGET / 2);
    assert_eq!(
        reused.simhash_count(),
        32,
        "checkout evicts the class-cap excess"
    );
    assert!(!reused.exceeds_limits());

    // So the step's first per-entity eviction pass evicts nothing.
    reused
        .shrink_to(usize::MAX)
        .expect("a reused session is clean");
    assert_eq!(reused.stats().simhash_evictions(), 0);
    assert_eq!(reused.simhash_count(), 32);
    build
        .db
        .close()
        .await
        .expect("rebound class cap database closes");
}

/// Checks `operation_id`'s retained session out as its next step would, then retains it again.
///
/// Asserts that the checked-out session is within every limit of its max-min
/// share, so the step's first per-entity eviction pass evicts nothing, and
/// returns whether checkout evicted entries to get it there. Returns `false`
/// when the operation retains no session.
async fn check_out_within_limits(
    driver: &VectorIndexDriver,
    operation_id: IndexOperationId,
    budget: usize,
) -> bool {
    let Some((checkpoint, held, bytes, others)) = ({
        let retained = driver
            .build_cache
            .retained
            .try_lock()
            .expect("no commit is trimming the retained sessions");
        retained
            .iter()
            .find(|retained| {
                retained.checkpoint.owner() == VectorPlanningOwner::Build(operation_id)
            })
            .map(|own| {
                let RetainedSession::Euclidean(session) = &own.session else {
                    unreachable!("golden builds retain Euclidean sessions");
                };
                (
                    own.build_checkpoint()
                        .expect("a build owns a build checkpoint")
                        .clone(),
                    (
                        session.item_count(),
                        session.neighbor_count(),
                        session.simhash_count(),
                    ),
                    own.session.retained_bytes(),
                    retained
                        .iter()
                        .filter(|other| {
                            other.checkpoint.owner() != VectorPlanningOwner::Build(operation_id)
                        })
                        .map(|other| other.session.retained_bytes())
                        .collect::<Vec<_>>(),
                )
            })
    }) else {
        return false;
    };
    let share = max_min_cap(
        budget,
        others.into_iter().chain(core::iter::once(usize::MAX)),
    )
    .expect("an unbounded demand exceeds a bounded budget");
    assert!(
        bytes <= share,
        "a reused session's bytes already fit its share"
    );

    let mut session = driver
        .build_cache
        .checkout::<vector::distance::Euclidean>(&checkpoint)
        .await;
    assert_eq!(session.max_payload_bytes(), share);
    assert!(
        !session.exceeds_limits(),
        "a reused session is checked out within its rebound limits"
    );
    let kept = (
        session.item_count(),
        session.neighbor_count(),
        session.simhash_count(),
    );
    assert!(kept.0 <= held.0 && kept.1 <= held.1 && kept.2 <= held.2);
    session
        .shrink_to(usize::MAX)
        .expect("a reused session is clean");
    let stats = session.stats();
    assert_eq!(
        stats.item_evictions() + stats.neighbor_evictions() + stats.simhash_evictions(),
        0,
        "the step's first per-entity eviction pass evicts nothing"
    );
    driver
        .build_cache
        .after_commit(
            operation_id,
            CommittedOperationStep::Progressed,
            committed_checkout(&checkpoint, session),
        )
        .await;
    kept != held
}

#[tokio::test]
async fn joining_builds_check_out_class_capped_sessions_within_their_caps() {
    // Golden sessions reach every class cap well under this budget, so the
    // caps bind before the bytes do.
    const BUDGET: usize = 128 * 1024;
    let driver = driver().with_build_cache_bytes(
        NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive"),
    );
    let mut first = GoldenBuild::start("vector-build-cache-class-caps-first").await;
    let mut second = GoldenBuild::start("vector-build-cache-class-caps-second").await;

    // `first` steps alone under the whole budget, then `second` joins.
    for _ in 0..2 {
        assert!(!check_out_within_limits(&driver, first.operation_id, BUDGET).await);
        assert_eq!(
            first.step(&driver).await,
            CommittedOperationStep::Progressed
        );
    }
    let mut evicted = false;
    for _ in 0..2 {
        for build in [&mut second, &mut first] {
            evicted |= check_out_within_limits(&driver, build.operation_id, BUDGET).await;
            assert_eq!(
                build.step(&driver).await,
                CommittedOperationStep::Progressed
            );
        }
    }
    assert!(
        evicted,
        "a joining build lowered a reused session's class caps below what it held"
    );
    assert_golden(first.finish(&driver).await, "first class-capped build");
    assert_golden(second.finish(&driver).await, "second class-capped build");
}

/// Pins how sessions of unbounded demand share the budget: build steps check
/// sessions out beside running and retained builds.
#[tokio::test]
async fn checked_out_sessions_split_the_budget_and_rebind_between_entities() {
    type Euclidean = vector::distance::Euclidean;
    // SimHash sessions reach their class cap of one entry per KiB before
    // their bytes, so the shares show in the SimHashes each may keep.
    const BUDGET: usize = 1 << 20;
    let build = GoldenBuild::start("vector-build-cache-checked-out-shares").await;
    let record = read_index(&build.db, build.scope, &build.definition).await;
    let operation = build.operation().await;
    let first = VectorBuildCheckpoint::new(&operation, &record, operation.progress().clone());
    let cache = VectorBuildCache::new(
        NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive"),
    );
    cache
        .after_commit(
            first.operation_id,
            CommittedOperationStep::Progressed,
            committed_session(
                &cache,
                &first,
                VectorBuildSession::<Euclidean>::with_test_simhashes(
                    NonZeroU64::new(1 << 40).expect("positive"),
                    900,
                ),
            ),
        )
        .await;

    // Alone, the build keeps its session and the whole budget.
    let mut stepping = cache.checkout::<Euclidean>(&first).await;
    assert_eq!(
        (stepping.simhash_count(), stepping.max_payload_bytes()),
        (900, BUDGET)
    );

    // Another build halves the share. The running build keeps its binding
    // until its next entity boundary, then shrinks to the half.
    let publication = cache.checkout_fresh::<Euclidean>().await;
    assert_eq!(publication.max_payload_bytes(), BUDGET / 2);
    assert_eq!(stepping.max_payload_bytes(), BUDGET);
    stepping.rebind().await;
    assert_eq!(
        (stepping.simhash_count(), stepping.max_payload_bytes()),
        (BUDGET / 2 / 1024, BUDGET / 2)
    );

    // A third splits it three ways.
    let mut second = cache.checkout_fresh::<Euclidean>().await;
    assert_eq!(second.max_payload_bytes(), BUDGET / 3);
    stepping.rebind().await;
    assert_eq!(
        (stepping.simhash_count(), stepping.max_payload_bytes()),
        (BUDGET / 3 / 1024, BUDGET / 3)
    );

    // Released checkouts leave the share low until the next rebalance.
    drop((publication, second));
    stepping.rebind().await;
    assert_eq!(stepping.max_payload_bytes(), BUDGET / 3);
    let held = stepping.simhash_count();
    let held_bytes = stepping
        .retained_bytes()
        .expect("the session is measurable");
    cache
        .after_commit(
            first.operation_id,
            CommittedOperationStep::Progressed,
            committed_checkout(&first, stepping),
        )
        .await;

    // Beside the retained build, another takes the rest of the budget, and a
    // rising share rebinds without evicting.
    second = cache.checkout_fresh::<Euclidean>().await;
    assert_eq!(second.max_payload_bytes(), BUDGET - held_bytes);
    let mut stepping = cache.checkout::<Euclidean>(&first).await;
    assert_eq!(
        (stepping.simhash_count(), stepping.max_payload_bytes()),
        (held, BUDGET / 2)
    );
    drop(second);
    let another = another_operation(&first);
    cache
        .after_commit(
            another.operation_id,
            CommittedOperationStep::Progressed,
            committed_session(&cache, &another, VectorBuildSession::new(NonZeroU64::MIN)),
        )
        .await;
    stepping.rebind().await;
    assert_eq!(
        (stepping.simhash_count(), stepping.max_payload_bytes()),
        (held, BUDGET),
        "the next rebalance returns the released share, and rebinding evicts nothing"
    );
    build
        .db
        .close()
        .await
        .expect("checked-out shares database closes");
}

/// Target of the publication sessions in budget tests.
fn budget_target(index_id: u64) -> QueueTarget {
    QueueTarget::new(
        DataScope::LegacyUnscoped,
        IndexId::new(index_id).expect("fixture index id"),
        IndexGenerationId::initial(),
    )
}

/// Returns the bytes every retained session holds plus the share every live
/// lease is bound to: at most the budget after any rebalance.
fn committed_and_leased(cache: &VectorBuildCache) -> usize {
    let retained = cache
        .retained
        .try_lock()
        .expect("no rebalance is trimming the retained sessions")
        .iter()
        .map(|retained| retained.session.retained_bytes())
        .sum::<usize>();
    let leased = cache
        .leases
        .live
        .lock()
        .values()
        .map(|lease| usize::try_from(lease.share.get()).expect("share fits usize"))
        .sum::<usize>();
    retained + leased
}

/// Replaces `session`'s rows with `simhashes` fixture SimHashes, free of
/// class caps, and returns the bytes it then holds.
fn fill<D: Distance>(session: &mut CheckedOutSession<D>, simhashes: u64) -> usize {
    **session = VectorBuildSession::with_test_simhashes(
        NonZeroU64::new(1 << 40).expect("positive"),
        simhashes,
    );
    session
        .retained_bytes()
        .expect("the fixture session is measurable")
}

/// A session offered for retention keeps its lease until its commit settles,
/// so a checkout meanwhile is bound beside it rather than over it, and the
/// budget counts it once: as a lease, then as retained bytes.
#[tokio::test]
async fn offered_publication_sessions_stay_leased_until_their_commit_settles() {
    type Euclidean = vector::distance::Euclidean;
    const BUDGET: usize = 1 << 20;
    let cache = VectorBuildCache::new(
        NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive"),
    );
    let gates = IndexScopeGates::default();
    let target = budget_target(7);
    let permit = gates.publication_permit(target).await;
    let live = || cache.leases.live.lock().len();
    let whole = NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive");

    // A publication plans a session over half the budget and offers it.
    let mut planning = cache
        .checkout_publication::<Euclidean>(&permit, None, whole)
        .await;
    assert_eq!(planning.max_payload_bytes(), BUDGET);
    let large = fill(&mut planning, 6_000);
    assert!(large > BUDGET / 2 && large < BUDGET);
    let offered = OfferedVectorBuild::publication(publication_checkpoint(target), planning)
        .expect("a clean session is offered");

    // A build checking out while that commit is in flight gets half, not all.
    let build = cache.checkout_fresh::<Euclidean>().await;
    assert_eq!(build.max_payload_bytes(), BUDGET / 2);
    assert_eq!(live(), 2);

    // Retaining the session releases its lease under the same lock: it is
    // counted once, as retained bytes trimmed to its half.
    cache
        .retain_publication(&permit, offered, PublicationBacklog::Pending)
        .await;
    assert_eq!(live(), 1);
    assert!(committed_and_leased(&cache) <= BUDGET);
    assert_eq!(
        cache.retained_publication(target),
        Some(publication_checkpoint(target))
    );
    drop(build);

    // A small offered session is counted at its bytes, leaving the rest.
    let mut planning = cache
        .checkout_publication::<Euclidean>(&permit, None, whole)
        .await;
    assert!(cache.retained_publication(target).is_none());
    let small = fill(&mut planning, 10);
    let offered = OfferedVectorBuild::publication(publication_checkpoint(target), planning)
        .expect("a clean session is offered");
    let build = cache.checkout_fresh::<Euclidean>().await;
    assert_eq!(build.max_payload_bytes(), BUDGET - small);

    // An offer dropped with its failed commit releases its lease, and the
    // next rebalance returns its share.
    drop(offered);
    assert_eq!(live(), 1);
    drop(build);
    assert_eq!(live(), 0);
    assert!(cache.retained_publication(target).is_none());
    assert_eq!(
        cache
            .checkout_fresh::<Euclidean>()
            .await
            .max_payload_bytes(),
        BUDGET
    );
}

/// A build step's session stays leased while the outbox commits its step.
#[tokio::test]
async fn offered_build_sessions_stay_leased_until_their_commit_settles() {
    type Euclidean = vector::distance::Euclidean;
    const BUDGET: usize = 1 << 20;
    let build = GoldenBuild::start("vector-build-cache-offered-build").await;
    let record = read_index(&build.db, build.scope, &build.definition).await;
    let operation = build.operation().await;
    let first = VectorBuildCheckpoint::new(&operation, &record, operation.progress().clone());
    let cache = VectorBuildCache::new(
        NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive"),
    );

    let mut stepping = cache.checkout::<Euclidean>(&first).await;
    assert_eq!(stepping.max_payload_bytes(), BUDGET);
    let large = fill(&mut stepping, 6_000);
    assert!(large > BUDGET / 2);
    let state = committed_checkout(&first, stepping);

    // The step's outbox commit is pending: a concurrent step is bound beside it.
    let concurrent = cache.checkout_fresh::<Euclidean>().await;
    assert_eq!(concurrent.max_payload_bytes(), BUDGET / 2);
    assert_eq!(cache.leases.live.lock().len(), 2);
    cache
        .after_commit(
            first.operation_id,
            CommittedOperationStep::Progressed,
            state,
        )
        .await;
    assert_eq!(cache.leases.live.lock().len(), 1);
    assert_eq!(retained_checkpoints(&cache), vec![first.clone()]);
    assert!(committed_and_leased(&cache) <= BUDGET);

    // A step whose commit failed drops its state and releases its lease.
    drop(concurrent);
    let stepping = cache.checkout::<Euclidean>(&first).await;
    drop(committed_checkout(&first, stepping));
    assert_eq!(cache.leases.live.lock().len(), 0);
    assert!(retained_checkpoints(&cache).is_empty());
    build
        .db
        .close()
        .await
        .expect("offered build database closes");
}

/// A publication demands only what it resumes with plus the larger of that
/// and its input allowance, so a small target leaves a concurrent build the
/// rest of the budget, and a growing one at least doubles until it reaches
/// its fair share.
#[tokio::test]
async fn publication_leases_demand_what_they_resume_with_plus_headroom() {
    type Euclidean = vector::distance::Euclidean;
    const BUDGET: usize = 1 << 20;
    const ALLOWANCE: usize = 64 * 1024;
    let cache = VectorBuildCache::new(
        NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive"),
    );
    let allowance =
        NonZeroU64::new(u64::try_from(ALLOWANCE).expect("allowance fits u64")).expect("positive");
    let gates = IndexScopeGates::default();
    let (target, other) = (budget_target(7), budget_target(8));
    let (permit, other_permit) = (
        gates.publication_permit(target).await,
        gates.publication_permit(other).await,
    );

    // Alone, a fresh publication is bound to its allowance, and a smaller
    // allowance to a sixteenth of the budget, so its session can still grow.
    let alone = cache
        .checkout_publication::<Euclidean>(&permit, None, allowance)
        .await;
    assert_eq!(alone.max_payload_bytes(), ALLOWANCE);
    drop(alone);
    let alone = cache
        .checkout_publication::<Euclidean>(&permit, None, NonZeroU64::MIN)
        .await;
    assert_eq!(
        alone.max_payload_bytes(),
        BUDGET / MAX_RETAINED_PUBLICATIONS
    );
    drop(alone);

    // A running build takes the whole budget. A publication beside it takes
    // only its allowance, so rebinding keeps all 800 of the build's
    // SimHashes; half the budget would allow 512.
    let mut build = cache.checkout_fresh::<Euclidean>().await;
    assert_eq!(build.max_payload_bytes(), BUDGET);
    fill(&mut build, 800);
    let publication = cache
        .checkout_publication::<Euclidean>(&permit, None, allowance)
        .await;
    assert_eq!(publication.max_payload_bytes(), ALLOWANCE);
    build.rebind().await;
    assert_eq!(
        (build.max_payload_bytes(), build.simhash_count()),
        (BUDGET - ALLOWANCE, 800)
    );

    // A second publication and the build still split exactly the budget.
    let second = cache
        .checkout_publication::<Euclidean>(&other_permit, None, allowance)
        .await;
    assert_eq!(second.max_payload_bytes(), ALLOWANCE);
    build.rebind().await;
    assert_eq!(
        (build.max_payload_bytes(), build.simhash_count()),
        (BUDGET - 2 * ALLOWANCE, 800)
    );
    assert_eq!(committed_and_leased(&cache), BUDGET);

    // A released lease's demand leaves at the next rebalance.
    drop((publication, second));
    let publication = cache
        .checkout_publication::<Euclidean>(&permit, None, allowance)
        .await;
    build.rebind().await;
    assert_eq!(build.max_payload_bytes(), BUDGET - ALLOWANCE);
    drop(publication);

    // A resumed session demands its bytes plus the larger of them and the
    // allowance, capped at its fair share beside the build.
    for simhashes in [10, 1_000, 6_000] {
        let mut planning = cache
            .checkout_publication::<Euclidean>(&permit, None, allowance)
            .await;
        let held = fill(&mut planning, simhashes);
        let committed = publication_checkpoint(target);
        cache
            .retain_publication(
                &permit,
                OfferedVectorBuild::publication(committed, planning)
                    .expect("a clean session is offered"),
                PublicationBacklog::Pending,
            )
            .await;
        // Only this session is retained, trimmed to its fair share.
        let retained = cache
            .retained
            .try_lock()
            .expect("no rebalance is trimming the retained sessions")
            .iter()
            .map(|retained| retained.session.retained_bytes())
            .sum::<usize>();
        assert!(retained <= held);
        let held = retained;
        let resumed = cache
            .checkout_publication::<Euclidean>(&permit, Some(&committed), allowance)
            .await;
        let demand = held + held.max(ALLOWANCE);
        assert_eq!(
            resumed.max_payload_bytes(),
            demand.min(BUDGET / 2),
            "{simhashes} SimHashes"
        );
        assert!(
            resumed.simhash_count() > 0,
            "the checkout resumed the session"
        );
        assert!(committed_and_leased(&cache) <= BUDGET);
    }
}

/// Queue publication plans within the budget builds retain their sessions
/// in: an attempt beside a retained build session over half the budget trims
/// that session to its half, and the session of the attempt that drained its
/// queue gives way to the build's next step.
#[tokio::test]
async fn publication_shares_the_planning_budget_with_a_retained_build() {
    use crate::encoding::v2::values::indexes::operation_queue;
    use crate::index_lifecycle::queue::{self, backlog, publication};

    const BUDGET: usize = 64 * 1024;
    // A trimmed session can end up to one evicted entry under its cap.
    const ENTRY_SLACK: usize = 1024;
    let driver = driver().with_build_cache_bytes(
        NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive"),
    );
    let mut active = GoldenBuild::start("vector-build-cache-publication-share").await;
    let operation = active.operation().await;
    let record = read_index(&active.db, active.scope, &active.definition).await;
    let retained_build = another_operation(&VectorBuildCheckpoint::new(
        &operation,
        &record,
        operation.progress().clone(),
    ));
    assert_eq!(
        drive_to_terminal(
            &active.db,
            &driver,
            active.operation_id,
            &mut active.claim_sequence
        )
        .await,
        CommittedOperationStep::Completed
    );
    let held = VectorBuildSession::<vector::distance::Euclidean>::with_test_simhashes(
        NonZeroU64::new(1 << 40).expect("positive"),
        500,
    );
    let held_bytes = held
        .retained_bytes()
        .expect("the fixture session is measurable");
    assert!((BUDGET / 2 + ENTRY_SLACK..=BUDGET).contains(&held_bytes));
    driver
        .build_cache
        .after_commit(
            retained_build.operation_id,
            CommittedOperationStep::Progressed,
            committed_session(&driver.build_cache, &retained_build, held),
        )
        .await;

    let record = read_index(&active.db, active.scope, &active.definition).await;
    let target =
        queue::QueueTarget::new(active.scope, record.index_id(), record.state().generation());
    let operations = [operation_queue::QueuedOperation::new(
        operation_queue::QueuedOperationId::generate(),
        IndexEntity {
            kind: IndexElementKind::Node,
            id: IndexEntityId::new(GOLDEN_ENTITIES),
        },
        operation_queue::QueuedPayload::Vector(operation_queue::QueuedVectorPayload {
            previous: None,
            replacement: Some(
                operation_queue::QueuedVectorReplacement::try_new(
                    TextPartition::Unpartitioned,
                    integral_vector(GOLDEN_ENTITIES, GOLDEN_DIMENSION).into(),
                )
                .expect("fixture replacement is finite"),
            ),
        }),
    )];
    // The row layout stages plain puts, so this raw database needs no queue
    // merge operator.
    let store = Arc::new(queue::storage::QueueStore::new(
        crate::config::QueueLayout::Rows,
        1 << 20,
        1 << 20,
        crate::index_lifecycle::queue::resolutions::ResolutionBudget::default(),
    ));
    let transaction = active
        .db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("enqueue transaction opens");
    let mut changes = queue::shared::QueueChanges::default();
    store
        .stage_enqueue(
            &transaction,
            &mut changes,
            target,
            operation_queue::QueueOperand::enqueue(&operations).expect("fixture operand encodes"),
            &operations,
        )
        .expect("fixture operation stages");
    crate::transaction::applied::commit(transaction, store.shared().begin_commit(changes))
        .await
        .expect("fixture operations commit");
    let publisher = publication::QueuePublisher::new(
        Arc::new(active.db.clone()),
        backlog::IndexOperationBacklog::new(
            backlog::BacklogLimits {
                max_retained_bytes: u64::MAX,
                max_members: u64::MAX,
            },
            crate::index_lifecycle::worker::IndexWorkerWakeHandle::default(),
        ),
        Arc::clone(&store),
        Arc::clone(&driver.scope_gates),
        publication::VectorPublicationResources {
            cache_registry: Arc::clone(&driver.cache_registry),
            simhasher_registry: Arc::clone(&driver.simhasher_registry),
            batch_reads: driver.batch_reads,
            planning_cache: driver.build_cache(),
            presearch_workers: None,
        },
        limits_with_output_operations(2_048),
        publication::TextPublicationResources {
            object_store: Arc::new(InMemory::new()),
            database: "vector-build-cache-publication-share".to_string(),
            limits: SearchIndexBackfillLimits::default().active_text_mutation(),
            pending_analyses: Arc::new(crate::search::text::pending::PendingTextAnalyses::new(
                NonZeroU64::MIN,
            )),
        },
    );
    assert_eq!(
        publisher
            .publish_once(target)
            .await
            .expect("the queued insert publishes"),
        publication::PublicationOutcome::Published {
            operations: 1,
            entities: 1
        }
    );
    let retained_bytes = |owner: VectorPlanningOwner| {
        driver
            .build_cache
            .retained
            .try_lock()
            .expect("no rebalance is trimming the retained sessions")
            .iter()
            .find(|retained| retained.checkpoint.owner() == owner)
            .map(|retained| retained.session.retained_bytes())
    };
    let trimmed = retained_bytes(VectorPlanningOwner::Build(retained_build.operation_id))
        .expect("the build's session stays retained");
    assert!(
        (BUDGET / 2 - ENTRY_SLACK..=BUDGET / 2).contains(&trimmed),
        "the publication's checkout trimmed the build to its half: {trimmed}"
    );
    let published = retained_bytes(VectorPlanningOwner::Publication(target))
        .expect("the committed publication retains its session");
    assert!(published > 0);
    assert!(
        trimmed + published <= BUDGET,
        "retained sessions stay within the budget: {trimmed} + {published}"
    );

    // The commit drained the target, so its session holds only spare budget:
    // the next build step takes the whole budget and drops it.
    let stepping = driver
        .build_cache
        .checkout::<vector::distance::Euclidean>(&retained_build)
        .await;
    assert_eq!(stepping.max_payload_bytes(), BUDGET);
    assert_eq!(
        retained_bytes(VectorPlanningOwner::Publication(target)),
        None
    );
    drop(stepping);
    active
        .db
        .close()
        .await
        .expect("publication share database closes");
}

/// Returns a Scan checkpoint of a new build operation, with no database behind it.
fn scan_checkpoint() -> VectorBuildCheckpoint {
    let bound = IndexCursor::try_new(
        DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::NodeProperty(crate::encoding::v2::keys::NodePropertyKey::new(1)),
        }
        .to_bytes(),
    )
    .expect("source key is a valid cursor");
    VectorBuildCheckpoint {
        operation_id: IndexOperationId::new_v4(),
        generation: IndexGenerationId::initial(),
        index_record_revision: crate::index_lifecycle::IndexRevision::initial(),
        progress: IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::Scan(SourceScanProgress {
                inclusive_upper_bound: bound,
                cursor: None,
                counters: OperationCounters::default(),
            }),
        )),
    }
}

/// Retains a session of `simhashes` fixture SimHashes for `target`,
/// committed with `backlog` left, and returns the bytes it held. Its checkout
/// claims only the smallest publication demand, so it drops no other session.
async fn retain_filled(
    cache: &VectorBuildCache,
    gates: &IndexScopeGates,
    target: QueueTarget,
    simhashes: u64,
    backlog: PublicationBacklog,
) -> usize {
    let permit = gates.publication_permit(target).await;
    let mut planning = cache
        .checkout_publication::<vector::distance::Euclidean>(&permit, None, NonZeroU64::MIN)
        .await;
    let held = fill(&mut planning, simhashes);
    cache
        .retain_publication(
            &permit,
            OfferedVectorBuild::publication(publication_checkpoint(target), planning)
                .expect("a clean session is offered"),
            backlog,
        )
        .await;
    held
}

/// Returns the bytes of the session retained for `target`.
fn publication_bytes(cache: &VectorBuildCache, target: QueueTarget) -> Option<usize> {
    cache
        .retained
        .try_lock()
        .expect("no rebalance is trimming the retained sessions")
        .iter()
        .find(|retained| retained.checkpoint.owner() == VectorPlanningOwner::Publication(target))
        .map(|retained| retained.session.retained_bytes())
}

/// A session retained by a commit that drained its target demands nothing:
/// drained sessions keep, newest first, only what the leases and pending
/// sessions leave free, so a build step takes the whole budget and drops
/// them, while a pending session splits the budget with it.
#[tokio::test]
async fn drained_publication_sessions_keep_only_spare_budget() {
    type Euclidean = vector::distance::Euclidean;
    const BUDGET: usize = 1 << 20;
    let cache = VectorBuildCache::new(
        NonZeroU64::new(u64::try_from(BUDGET).expect("budget fits u64")).expect("positive"),
    );
    let gates = IndexScopeGates::default();
    let (older, newer) = (budget_target(7), budget_target(8));
    let other = gates.publication_permit(budget_target(9)).await;
    let claiming = |bytes: usize| {
        NonZeroU64::new(u64::try_from(bytes).expect("claim fits u64")).expect("positive")
    };

    // Drained sessions that fit beside each other keep every byte.
    let held = retain_filled(&cache, &gates, older, 3_000, PublicationBacklog::Drained).await;
    assert_eq!(
        retain_filled(&cache, &gates, newer, 3_000, PublicationBacklog::Drained).await,
        held
    );
    assert!(2 * held < BUDGET);
    assert_eq!(
        (
            publication_bytes(&cache, older),
            publication_bytes(&cache, newer)
        ),
        (Some(held), Some(held))
    );

    // A lease claims its demand first. The newest drained session keeps its
    // bytes and the older shrinks to what is left.
    let claim = BUDGET - held - held / 2;
    let lease = cache
        .checkout_publication::<Euclidean>(&other, None, claiming(claim))
        .await;
    assert_eq!(lease.max_payload_bytes(), claim);
    assert_eq!(publication_bytes(&cache, newer), Some(held));
    let rest = publication_bytes(&cache, older).expect("the older session keeps the rest");
    assert!(rest > 0 && rest <= held / 2, "{rest}");
    assert!(committed_and_leased(&cache) <= BUDGET);
    drop(lease);

    // A larger claim leaves part of the newest and none of the older.
    let lease = cache
        .checkout_publication::<Euclidean>(&other, None, claiming(BUDGET - held / 2))
        .await;
    let rest = publication_bytes(&cache, newer).expect("the newest session keeps the rest");
    assert!(rest > 0 && rest <= held / 2, "{rest}");
    assert_eq!(publication_bytes(&cache, older), None);
    assert!(committed_and_leased(&cache) <= BUDGET);
    drop(lease);

    // A build step claims the whole budget and drops every drained session.
    let build = cache.checkout_fresh::<Euclidean>().await;
    assert_eq!(build.max_payload_bytes(), BUDGET);
    assert_eq!(publication_bytes(&cache, newer), None);
    drop(build);

    // A pending session instead splits the budget with the build.
    let held = retain_filled(&cache, &gates, older, 6_000, PublicationBacklog::Pending).await;
    assert!(held > BUDGET / 2);
    let build = cache.checkout_fresh::<Euclidean>().await;
    assert_eq!(build.max_payload_bytes(), BUDGET / 2);
    let trimmed = publication_bytes(&cache, older).expect("a pending session stays beside a build");
    assert!(trimmed <= BUDGET / 2, "{trimmed}");
    drop(build);

    // A drained target's next attempt resumes its own session.
    let held = retain_filled(&cache, &gates, newer, 10, PublicationBacklog::Drained).await;
    let permit = gates.publication_permit(newer).await;
    let resumed = cache
        .checkout_publication::<Euclidean>(
            &permit,
            Some(&publication_checkpoint(newer)),
            PUBLICATION_ALLOWANCE,
        )
        .await;
    assert_eq!(
        resumed.retained_bytes().expect("the session is measurable"),
        held
    );
}

/// Publication commits never evict a build's session, and more targets with
/// queued work than [`MAX_RETAINED_PUBLICATIONS`] keep that many warm under
/// round-robin instead of each commit evicting the next target's session. A
/// drained session gives its slot up to a new target.
#[tokio::test]
async fn publication_sessions_are_bounded_without_evicting_pending_targets_or_builds() {
    type Euclidean = vector::distance::Euclidean;
    let cache = VectorBuildCache::new(NonZeroU64::new(64 << 20).expect("positive"));
    let gates = IndexScopeGates::default();
    let builds = (0..MAX_RETAINED_VECTOR_BUILDS)
        .map(|_| scan_checkpoint())
        .collect::<Vec<_>>();
    for build in &builds {
        cache
            .after_commit(
                build.operation_id,
                CommittedOperationStep::Progressed,
                committed_session(&cache, build, VectorBuildSession::new(NonZeroU64::MIN)),
            )
            .await;
    }
    let targets = (1..=u64::try_from(MAX_RETAINED_PUBLICATIONS + 4).expect("count fits u64"))
        .map(budget_target)
        .collect::<Vec<_>>();
    let committed = |target, round: u64| VectorPublicationCheckpoint {
        commit: NonZeroU64::new(round + 1).expect("positive"),
        ..publication_checkpoint(target)
    };
    let mut warm = Vec::new();
    for round in 0..3_u64 {
        let mut hits = 0;
        for target in &targets {
            let reuse = round
                .checked_sub(1)
                .map(|previous| committed(*target, previous));
            hits += usize::from(
                reuses_marked_publication::<Euclidean>(&cache, &gates, *target, reuse).await,
            );
            retain_marked_publication(
                &cache,
                &gates,
                committed(*target, round),
                PublicationBacklog::Pending,
            )
            .await;
        }
        warm.push(hits);
    }
    assert_eq!(
        warm,
        [0, MAX_RETAINED_PUBLICATIONS, MAX_RETAINED_PUBLICATIONS],
        "the first targets stay warm and the rest plan cold"
    );
    assert_eq!(
        retained_checkpoints(&cache),
        builds,
        "publication commits evict no build session"
    );
    assert!(targets[MAX_RETAINED_PUBLICATIONS..]
        .iter()
        .all(|target| cache.retained_publication(*target).is_none()));

    // Once a retained target drains, a new target takes its slot.
    let (first, last) = (targets[0], targets[targets.len() - 1]);
    retain_marked_publication(
        &cache,
        &gates,
        committed(first, 3),
        PublicationBacklog::Drained,
    )
    .await;
    assert_eq!(cache.retained_publication(first), Some(committed(first, 3)));
    retain_marked_publication(
        &cache,
        &gates,
        committed(last, 3),
        PublicationBacklog::Pending,
    )
    .await;
    assert_eq!(cache.retained_publication(last), Some(committed(last, 3)));
    assert!(
        cache.retained_publication(first).is_none(),
        "the drained session gave its slot up"
    );
    assert_eq!(retained_checkpoints(&cache), builds);

    // More builds than their own bound evict the oldest build only.
    let newest = scan_checkpoint();
    cache
        .after_commit(
            newest.operation_id,
            CommittedOperationStep::Progressed,
            committed_session(&cache, &newest, VectorBuildSession::new(NonZeroU64::MIN)),
        )
        .await;
    assert_eq!(
        retained_checkpoints(&cache),
        builds[1..]
            .iter()
            .cloned()
            .chain([newest])
            .collect::<Vec<_>>()
    );
    assert_eq!(cache.retained_publication(last), Some(committed(last, 3)));
}

#[test]
fn max_min_cap_splits_the_budget_fairly() {
    for (sizes, cap) in [
        (vec![], None),
        (vec![10, 20], None),
        (vec![50, 50], None),
        (vec![10, 30, 60], None),
        (vec![60, 60], Some(50)),
        (vec![60, 10, 60], Some(45)),
        (vec![10, 40, 60], Some(50)),
        (vec![usize::MAX], Some(100)),
        (vec![10, usize::MAX], Some(90)),
        (vec![60, usize::MAX], Some(50)),
        (vec![60, 60, usize::MAX], Some(33)),
    ] {
        assert_eq!(max_min_cap(100, sizes.clone()), cap, "{sizes:?}");
    }
    assert_eq!(
        max_min_cap(usize::MAX, [0, usize::MAX]),
        None,
        "only an unbounded budget fits an unbounded demand"
    );
}

#[tokio::test]
async fn only_scan_checkpoints_retain_a_session() {
    let driver = driver();
    let mut build = GoldenBuild::start("vector-build-cache-stage-scope").await;
    loop {
        assert_eq!(
            build.step(&driver).await,
            CommittedOperationStep::Progressed
        );
        let progress = build.operation().await.progress().clone();
        let IndexOperationProgress::VectorBuild(VectorBuildProgress::Constructing(
            VectorBuildStage::Scan(_),
        )) = &progress
        else {
            assert_eq!(
                retained_checkpoint(&driver),
                None,
                "no step checks out a session at {progress:?}"
            );
            break;
        };
        assert_eq!(
            retained_checkpoint(&driver).map(|checkpoint| checkpoint.progress),
            Some(progress)
        );
    }
    assert_golden(build.finish(&driver).await, "stage-scoped retention");
}

/// Source mutations applied while a build is still scanning.
enum SourceChange {
    /// Replaces the vector and moves the entity to `tenant`.
    Upsert { entity_id: u64, tenant: i64 },
    /// Removes the indexed property.
    Remove { entity_id: u64 },
}

/// Chooses which driver runs each step of [`mutated_build_digests`].
enum StepDrivers {
    /// One driver retains its planning cache across every step.
    Shared(Box<VectorIndexDriver>),
    /// A new driver per step reproduces per-step planning sessions.
    FreshPerStep,
}

/// Drives one step with the shared driver or a new one.
async fn drive_with(
    db: &Db,
    drivers: &StepDrivers,
    operation_id: IndexOperationId,
    claim_sequence: &mut u64,
    limits: SearchIndexBatchLimits,
) -> CommittedOperationStep {
    match drivers {
        StepDrivers::Shared(shared) => {
            drive_one(db, shared.as_ref(), operation_id, claim_sequence, limits).await
        }
        StepDrivers::FreshPerStep => {
            drive_one(db, &driver(), operation_id, claim_sequence, limits).await
        }
    }
}

/// Builds a fixture whose sources change mid-build and digests every namespace.
///
/// Scanned and unscanned entities are replaced, removed, and (when
/// partitioned) moved between tenants. Writes made during a build are queued
/// for publication after activation, so the build itself sees only the source
/// rows: later scan steps plan changed and removed entities on top of
/// retained state, while already-scanned entities keep what was planned.
async fn mutated_build_digests(
    name: &str,
    partitioned: bool,
    drivers: StepDrivers,
) -> Vec<(usize, String)> {
    const ENTITIES: u64 = 48;
    const DIMENSION: usize = 8;
    // Every step commits, and each commit waits for the next WAL flush; a
    // short interval keeps the six builds from waiting out 100 ms each time.
    let db = Db::builder(name, Arc::new(InMemory::new()))
        .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
        .with_settings(slatedb::config::Settings {
            flush_interval: Some(Duration::from_millis(1)),
            ..Default::default()
        })
        .build()
        .await
        .expect("mutated build database opens");
    bootstrap_writer(&db)
        .await
        .expect("mutated build database bootstraps V2 metadata");
    let scope = DataScope::LegacyUnscoped;
    let runtime = VectorIndexDefinition::new_node(
        "Document",
        "embedding",
        DIMENSION,
        VectorDistanceMetric::Euclidean,
    )
    .expect("mutated fixture definition validates");
    let runtime = if partitioned {
        runtime
            .with_tenant_property("account_id")
            .expect("tenant property validates")
    } else {
        runtime
    };
    let definition = ValidatedDynamicIndexDefinition::Vector(
        ValidatedVectorIndexDefinition::try_from_runtime(&runtime)
            .expect("mutated fixture V2 definition validates"),
    );
    let source = |seed: u64, tenant: i64| {
        let mut properties = vec![
            Property::new("$label", PropertyValue::String("Document".to_string())),
            Property::new(
                "embedding",
                PropertyValue::F32Array(integral_vector(seed, DIMENSION)),
            ),
        ];
        if partitioned {
            properties.push(Property::new("account_id", PropertyValue::I64(tenant)));
        }
        properties
    };
    // One commit seeds every source; each commit waits for a WAL flush.
    let transaction = db
        .begin(IsolationLevel::Snapshot)
        .expect("fixture source transaction opens");
    for entity_id in 0..ENTITIES {
        let tenant = 10 + 10 * i64::try_from(entity_id % 3).expect("tenant index fits i64");
        transaction
            .put(
                source_key(scope, entity_id),
                encode_properties(&source(entity_id, tenant)),
            )
            .expect("fixture source stages");
        crate::index_lifecycle::label_source::testing::stage_member(
            &transaction,
            scope,
            IndexElementKind::Node,
            "Document",
            entity_id,
        )
        .await;
    }
    transaction.commit().await.expect("fixture sources commit");
    let (operation_id, index_id, generation) =
        create_build(&db, scope, &definition, ENTITIES - 1).await;
    // Small steps keep each round mid-scan; one entity still fits a step.
    let limits = limits_with_output_operations(160);
    let mut claim_sequence = 1;
    let rounds = [
        (
            3,
            vec![
                SourceChange::Upsert {
                    entity_id: 5,
                    tenant: 20,
                },
                SourceChange::Remove { entity_id: 7 },
                SourceChange::Upsert {
                    entity_id: 11,
                    tenant: 40,
                },
                SourceChange::Upsert {
                    entity_id: ENTITIES - 10,
                    tenant: 10,
                },
            ],
        ),
        (
            2,
            vec![
                SourceChange::Upsert {
                    entity_id: 5,
                    tenant: 30,
                },
                SourceChange::Remove { entity_id: 9 },
                SourceChange::Upsert {
                    entity_id: 7,
                    tenant: 40,
                },
            ],
        ),
    ];
    let mut seed = 1_000;
    for (steps, changes) in rounds {
        for _ in 0..steps {
            assert_eq!(
                drive_with(&db, &drivers, operation_id, &mut claim_sequence, limits).await,
                CommittedOperationStep::Progressed
            );
        }
        // Every round lands mid-scan, with the last entities still ahead.
        assert!(
            admitted_entities(&db, scope, operation_id).await < ENTITIES - 10,
            "changes land while the build scans"
        );
        // A round's changes touch distinct entities and commit together.
        let transaction = db
            .begin(IsolationLevel::Snapshot)
            .expect("fixture change transaction opens");
        for change in changes {
            let (entity_id, after) = match change {
                SourceChange::Upsert { entity_id, tenant } => {
                    seed += 1;
                    (entity_id, source(seed, tenant))
                }
                SourceChange::Remove { entity_id } => (
                    entity_id,
                    vec![Property::new(
                        "$label",
                        PropertyValue::String("Document".to_string()),
                    )],
                ),
            };
            transaction
                .put(source_key(scope, entity_id), encode_properties(&after))
                .expect("fixture change stages");
            crate::index_lifecycle::label_source::testing::stage_member(
                &transaction,
                scope,
                IndexElementKind::Node,
                "Document",
                entity_id,
            )
            .await;
        }
        transaction.commit().await.expect("fixture changes commit");
    }
    loop {
        match drive_with(&db, &drivers, operation_id, &mut claim_sequence, limits).await {
            CommittedOperationStep::Progressed => {}
            CommittedOperationStep::Completed => break,
            stopped @ (CommittedOperationStep::Blocked
            | CommittedOperationStep::TransientFailure) => {
                panic!("mutated build stopped at {stopped:?}")
            }
        }
    }
    let active = read_index(&db, scope, &definition).await;
    let IndexStateV2::Active {
        physical: PhysicalGeneration::Vector { layout, .. },
        ..
    } = active.state()
    else {
        panic!("completed mutated build is active");
    };
    let mut physical_index_ids = match layout {
        VectorPhysicalLayout::Unpartitioned { physical_index_id } => vec![*physical_index_id],
        VectorPhysicalLayout::Partitioned => mapping_values(&db, scope, index_id, generation)
            .await
            .into_iter()
            .map(|mapping| mapping.physical_index_id)
            .collect(),
    };
    physical_index_ids.sort_unstable();
    let mut digests = Vec::with_capacity(physical_index_ids.len());
    for physical_index_id in physical_index_ids {
        digests.push(physical_digest(&db, scope, physical_index_id).await);
    }
    db.close().await.expect("mutated build database closes");
    digests
}

#[tokio::test]
async fn mid_build_source_changes_plan_identically_on_retained_and_per_step_sessions() {
    for partitioned in [false, true] {
        let reference = mutated_build_digests(
            &format!("vector-build-mutated-fresh-{partitioned}"),
            partitioned,
            StepDrivers::FreshPerStep,
        )
        .await;
        assert!(!reference.is_empty());
        if partitioned {
            assert!(reference.len() >= 3, "every tenant owns a namespace");
        }
        for (label, driver) in [
            ("shared", driver()),
            (
                "evicting",
                driver()
                    .with_build_cache_bytes(NonZeroU64::new(8 * 1024).expect("budget is positive")),
            ),
        ] {
            let digests = mutated_build_digests(
                &format!("vector-build-mutated-{label}-{partitioned}"),
                partitioned,
                StepDrivers::Shared(Box::new(driver)),
            )
            .await;
            assert_eq!(digests, reference, "{label} partitioned={partitioned}");
        }
    }
}

/// Returns user plus system CPU seconds consumed by this process.
fn process_cpu_seconds() -> f64 {
    let mut usage = core::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: `getrusage` fully initializes the provided `rusage` on success.
    let status = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    assert_eq!(status, 0, "getrusage succeeds for the current process");
    // SAFETY: the successful call above initialized every field.
    let usage = unsafe { usage.assume_init() };
    let seconds = |time: libc::timeval| time.tv_sec as f64 + time.tv_usec as f64 / 1_000_000.0;
    seconds(usage.ru_utime) + seconds(usage.ru_stime)
}

/// Reports source-backfill throughput for 20k 128-dimensional cosine vectors.
///
/// Run with `cargo test -p db --lib --release -- --ignored --nocapture
/// vector_source_backfill_throughput_report`. Process CPU seconds are
/// reported beside wall time because shared build hosts distort wall time.
#[tokio::test]
#[ignore = "manual throughput report; run in release mode"]
async fn vector_source_backfill_throughput_report() {
    const ENTITIES: u64 = 20_000;
    const DIMENSION: usize = 128;
    let db = test_db("vector-build-throughput-report").await;
    let scope = DataScope::LegacyUnscoped;
    let definition = vector_definition(DIMENSION, VectorDistanceMetric::Cosine);
    seed_sources(&db, scope, ENTITIES, |entity_id| {
        unit_range_vector(entity_id, DIMENSION)
    })
    .await;
    let cpu_before = process_cpu_seconds();
    let report = build_to_active(
        &db,
        scope,
        &definition,
        ENTITIES,
        &driver(),
        SearchIndexBackfillLimits::default().batch(),
    )
    .await;
    let cpu_seconds = process_cpu_seconds() - cpu_before;
    let quarter = ENTITIES as f64 / 4.0;
    let mut previous = Duration::ZERO;
    for (index, elapsed) in report.quarter_elapsed.iter().enumerate() {
        println!(
            "quarter {} vectors/s={:.1}",
            index + 1,
            quarter / (*elapsed - previous).as_secs_f64()
        );
        previous = *elapsed;
    }
    println!(
        "vectors={ENTITIES} dimension={DIMENSION} steps={} scan={:.2}s scan vectors/s={:.1} total={:.2}s cpu={:.2}s vectors/cpu-s={:.1}",
        report.steps,
        report.scan_elapsed.as_secs_f64(),
        ENTITIES as f64 / report.scan_elapsed.as_secs_f64(),
        report.elapsed.as_secs_f64(),
        cpu_seconds,
        ENTITIES as f64 / cpu_seconds,
    );
    db.close().await.expect("throughput database closes");
}
