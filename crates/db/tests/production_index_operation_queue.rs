//! Public contracts for queued asynchronous vector/text index work.
//!
//! Requires `index-lifecycle-testing`. Contracts open writers with explicit
//! lifecycle scheduling, so queued operations stay pending until a contract
//! publishes them: admission limits, publication counters, lag, restart
//! discovery, retired-generation discard, and hidden-build deferral are
//! observed through the public API alone. The ledger, reconciliation, codec,
//! and fail-closed open contracts are unit tests of `index_lifecycle::queue`.

use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use db::config::{
    DbConfig, IndexOperationQueueTuning, IndexOperationQueueTuningError, QueueLayout,
    SearchIndexBackfillLimits, SearchIndexBatchLimits, TextIndexDefinition, VectorIndexDefinition,
};
use db::encoding::v2::keys::scope::DataScope;
use db::error::{HelixDbError, IndexBackpressureResource};
use db::index_lifecycle::{
    IndexDdlReceipt, IndexOperationBlockerCode, IndexOperationId, IndexOperationStatus,
    ValidatedDynamicIndexDefinition,
};
use db::index_lifecycle_testing::{
    LifecycleTestController, LifecycleTestScheduling, LifecycleWorkTarget,
};
use db::query_service::HelixQueryService;
use db::search::vector::VectorDistanceMetric;
use db::{HelixDB, HelixDbSource, ProcessLocalDatabaseToken, PublicationLagHistogram};
use helix_ast::error_code::QueryErrorCode;
use helix_ast::error_code::QueryFailureClass;
use helix_ast::graph::NodeRef;
use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
use helix_ast::query::{QueryRequest, SearchConsistency};
use helix_ast::value::PropertyInput;
use helix_ast::{batch, traversal};
use helix_planner::{context, ir};
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::ObjectStore;

const LABEL: &str = "Doc";
const BODY: &str = "body";
const EMBEDDING: &str = "embedding";
const OPERATION_TIMEOUT: Duration = Duration::from_secs(120);

/// Tuning validates before open and round-trips through the config; the lag
/// histogram and process-wide merge counters are readable public values.
#[test]
fn queue_tuning_lag_histogram_and_merge_counters_are_public_contracts() {
    let defaults = IndexOperationQueueTuning::default();
    assert_eq!(
        (
            defaults.max_retained_bytes().get(),
            defaults.max_members().get(),
            defaults.max_operand_bytes().get(),
            defaults.recovery_sweep_interval(),
            defaults.layout(),
        ),
        (
            1_000_000_000,
            250_000,
            8 * 1024 * 1024,
            Duration::from_secs(1),
            QueueLayout::Map
        )
    );
    let tuning = defaults
        .with_max_retained_bytes(nonzero(4_096))
        .expect("a small retained-byte ceiling is valid")
        .with_max_members(nonzero(7))
        .with_max_operand_bytes(nonzero(512))
        .with_recovery_sweep_interval(Duration::from_millis(250))
        .expect("a nonzero sweep interval is valid");
    assert_eq!(
        (
            tuning.max_retained_bytes().get(),
            tuning.max_members().get(),
            tuning.max_operand_bytes().get(),
            tuning.recovery_sweep_interval(),
        ),
        (4_096, 7, 512, Duration::from_millis(250))
    );
    let error = tuning
        .with_recovery_sweep_interval(Duration::ZERO)
        .expect_err("the sweep must run");
    assert_eq!(
        error,
        IndexOperationQueueTuningError::ZeroRecoverySweepInterval
    );
    assert_eq!(
        error.to_string(),
        "index operation queue recovery sweep interval must be nonzero"
    );
    let largest = IndexOperationQueueTuning::MAX_RETAINED_BYTES;
    assert_eq!(
        tuning
            .with_max_retained_bytes(nonzero(largest))
            .expect("the largest ceiling is valid")
            .max_retained_bytes()
            .get(),
        largest
    );
    let error = tuning
        .with_max_retained_bytes(nonzero(largest + 1))
        .expect_err("one byte more could outgrow a storage value");
    assert_eq!(
        error,
        IndexOperationQueueTuningError::RetainedBytesAboveQueueValueLimit {
            requested: largest + 1
        }
    );
    assert_eq!(
        error.to_string(),
        format!(
            "index operation queue max retained bytes {} exceed the queue value limit {largest}",
            largest + 1
        )
    );
    // Every operation is charged at least the smallest one's charge (an
    // id-only substring operation retains 20 bytes), so a lower ceiling could
    // admit nothing.
    let smallest = IndexOperationQueueTuning::MIN_RETAINED_BYTES;
    assert_eq!(
        smallest,
        IndexOperationQueueTuning::OPERATION_OVERHEAD_BYTES + 20
    );
    assert_eq!(
        tuning
            .with_max_retained_bytes(nonzero(smallest))
            .expect("the smallest ceiling is valid")
            .max_retained_bytes()
            .get(),
        smallest
    );
    for requested in [1, smallest - 1] {
        let error = tuning
            .with_max_retained_bytes(nonzero(requested))
            .expect_err("a ceiling below one operation's charge admits nothing");
        assert_eq!(
            error,
            IndexOperationQueueTuningError::RetainedBytesBelowOneOperation { requested }
        );
        assert_eq!(
            error.to_string(),
            format!(
                "index operation queue max retained bytes {requested} are below the charge of \
                 the smallest operation {smallest}"
            )
        );
    }
    assert_eq!(
        DbConfig::new()
            .with_index_operation_queue_tuning(tuning)
            .index_operation_queue(),
        tuning
    );

    let mut lag = PublicationLagHistogram::default();
    assert_eq!(lag.quantile_lower_bound(0.5), None);
    for micros in [3, 100, 101, 5_000] {
        lag.record(micros);
    }
    assert_eq!(
        (lag.count(), lag.sum_micros(), lag.max_micros()),
        (4, 5_204, 5_000)
    );
    assert_eq!(
        lag.buckets().collect::<Vec<_>>(),
        [(3, 1), (96, 2), (4_608, 1)]
    );
    assert_eq!(
        [0.0, 0.5, 1.0].map(|q| lag.quantile_lower_bound(q)),
        [Some(3), Some(96), Some(4_608)]
    );
    lag.record(u64::MAX);
    assert_eq!(lag.sum_micros(), u64::MAX, "the sum saturates");

    let merges = db::operation_queue_merge_stats();
    assert!(merges.partial.max_operands <= merges.partial.operands);
    assert!(merges.resolved.max_operands <= merges.resolved.operands);
}

/// A reopened writer charges every durable queue, including one whose
/// generation was dropped and replaced while its operations were pending,
/// and the publisher discards the retired queue instead of publishing it.
#[tokio::test]
async fn reopening_rediscovers_live_and_retired_queues() {
    let store = fixture(
        "queue-rediscovery",
        vec![vector_definition(), text_definition()],
    )
    .await;
    let tuning = IndexOperationQueueTuning::default();
    let db = open(
        "queue-rediscovery",
        &store,
        tuning,
        LifecycleTestScheduling::Explicit,
    )
    .await;
    for index in 0..3_u8 {
        db.query(QueryRequest::write(batch::write_batch().var_as(
            "created",
            traversal::g().add_n(
                LABEL,
                vec![
                    (EMBEDDING, PropertyInput::from(vec![f32::from(index), 1.0])),
                    (BODY, PropertyInput::from(format!("document {index}"))),
                ],
            ),
        )))
        .await
        .expect("document write commits");
    }
    assert_eq!(db.index_operation_queue_stats().pending_operations, 6);
    // Dropping and recreating the vector index moves its record to a new
    // generation, so no canonical record names the queued one any more.
    let controller = LifecycleTestController::new();
    let receipt = controller
        .drop_index(&db, DataScope::LegacyUnscoped, &vector_definition())
        .await
        .expect("drop is accepted");
    let IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
        panic!("dropping an Active index starts an operation: {receipt:?}");
    };
    assert!(
        matches!(
            drive(&db, operation_id).await,
            IndexOperationStatus::Succeeded { .. }
        ),
        "the drop completes"
    );
    let receipt = controller
        .create_index(
            &db,
            DataScope::LegacyUnscoped,
            vector_definition(),
            ir::IndexCreateMode::ErrorIfExists,
        )
        .await
        .expect("recreate is accepted");
    let IndexDdlReceipt::Accepted {
        operation_id,
        generation,
        ..
    } = receipt
    else {
        panic!("recreating a dropped index starts a build: {receipt:?}");
    };
    assert!(generation.get() > 1, "the rebuild owns a new generation");
    assert!(
        matches!(
            drive(&db, operation_id).await,
            IndexOperationStatus::Succeeded { .. }
        ),
        "the rebuild activates"
    );
    assert_eq!(
        db.index_operation_queue_stats().pending_operations,
        6,
        "retired work stays charged until discarded"
    );
    db.close().await.expect("fixture closes");

    let db = open(
        "queue-rediscovery",
        &store,
        tuning,
        LifecycleTestScheduling::Explicit,
    )
    .await;
    let stats = db.index_operation_queue_stats();
    assert_eq!(
        (
            stats.pending_operations,
            stats.pending_members,
            stats.discovered_operations,
            stats.committed_operations,
            stats.oldest_pending_micros,
        ),
        (6, 6, 6, 0, 0),
        "discovered work has no observed commit instant"
    );
    assert_eq!(
        db.publish_index_queues_for_lifecycle_testing()
            .await
            .expect("publication drains"),
        6
    );
    let stats = db.index_operation_queue_stats();
    assert_eq!(
        (
            stats.discarded_operations,
            stats.published_operations,
            stats.acknowledged_operations,
            stats.censored_acknowledgements,
            stats.pending_operations,
        ),
        (3, 3, 6, 6, 0)
    );
    assert_eq!(db.index_operation_publication_lag().count(), 0);
    db.close().await.expect("fixture closes");
}

/// Writes routed to a hidden build, including the repair of a row the build
/// could not have indexed, wait in its queue: publication defers until the
/// build activates, then publishes them.
#[tokio::test]
async fn writes_to_a_hidden_build_wait_for_activation() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = open(
        "queue-hidden-build",
        &store,
        IndexOperationQueueTuning::default(),
        LifecycleTestScheduling::Explicit,
    )
    .await;
    let invalid = created_id(
        db.query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "created",
                    traversal::g().add_n(LABEL, vec![(BODY, PropertyInput::from(7_i64))]),
                )
                .returning(["created"]),
        ))
        .await
        .expect("a non-text body commits before the index exists"),
    );
    let receipt = LifecycleTestController::new()
        .create_index(
            &db,
            DataScope::LegacyUnscoped,
            text_definition(),
            ir::IndexCreateMode::ErrorIfExists,
        )
        .await
        .expect("create is accepted");
    let IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
        panic!("a new definition starts a build: {receipt:?}");
    };
    db.planner_context_scoped(context::ParamBindings::default(), DataScope::LegacyUnscoped)
        .await
        .expect("the hidden build is routed");
    db.query(QueryRequest::write(
        batch::write_batch().var_as(
            "repaired",
            traversal::g()
                .n(NodeRef::from(invalid))
                .set_property(BODY, "repaired words".to_string()),
        ),
    ))
    .await
    .expect("repairing a row the build never indexed commits");
    db.query(text_write(&["late words"]))
        .await
        .expect("a late write commits");
    assert_eq!(db.index_operation_queue_stats().pending_operations, 2);

    let error = db
        .publish_index_queues_for_lifecycle_testing()
        .await
        .expect_err("a hidden build defers publication");
    assert!(
        matches!(&error, HelixDbError::InvariantViolation(message)
            if message.contains("stalled") && message.contains("Deferred")),
        "{error}"
    );
    assert_eq!(db.index_operation_queue_stats().deferred_attempts, 1);
    assert!(
        matches!(
            drive(&db, operation_id).await,
            IndexOperationStatus::Succeeded { .. }
        ),
        "the build activates"
    );
    assert_eq!(
        db.publish_index_queues_for_lifecycle_testing()
            .await
            .expect("an Active generation publishes"),
        2
    );
    assert_eq!(db.index_operation_queue_stats().pending_operations, 0);
    db.close().await.expect("fixture closes");
}

/// A blocker that names no entity has no repair, so once its build's queue
/// is saturated every write that would exceed the limits fails with
/// `index_build_blocked`.
#[tokio::test]
async fn a_build_blocked_on_no_entity_admits_nothing_beyond_the_limits() {
    let defaults = SearchIndexBackfillLimits::default();
    let batch = defaults.batch();
    // An input budget below one manifest root blocks the empty index's
    // partition scan on its manifest rather than on an entity.
    let one_byte = SearchIndexBackfillLimits::try_new(
        SearchIndexBatchLimits::try_new(
            batch.max_entities(),
            nonzero(1),
            batch.max_output_operations(),
            batch.max_output_bytes(),
            batch.max_single_vector_output_bytes(),
        )
        .expect("batch limits validate"),
        defaults.edge_property_read_batch(),
        defaults.text_artifacts(),
        defaults.text_compaction(),
    )
    .expect("a one-byte input budget validates");
    let db = HelixDB::open_with_object_store_for_index_lifecycle_testing(
        "queue-blocked-manifest",
        Arc::new(InMemory::new()),
        DbConfig::new()
            .with_index_operation_queue_tuning(
                IndexOperationQueueTuning::default().with_max_members(nonzero(1)),
            )
            .with_search_index_backfill_limits(one_byte),
        LifecycleTestScheduling::Explicit,
    )
    .await
    .expect("queue fixture opens");
    let receipt = LifecycleTestController::new()
        .create_index(
            &db,
            DataScope::LegacyUnscoped,
            text_definition(),
            ir::IndexCreateMode::ErrorIfExists,
        )
        .await
        .expect("create is accepted");
    let IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
        panic!("a new definition starts a build: {receipt:?}");
    };
    db.planner_context_scoped(context::ParamBindings::default(), DataScope::LegacyUnscoped)
        .await
        .expect("the hidden build is routed");
    let status = drive(&db, operation_id).await;
    assert!(
        matches!(
            status,
            IndexOperationStatus::Blocked {
                blocker_code: IndexOperationBlockerCode::ManifestLimit,
                ..
            }
        ),
        "{status:?}"
    );
    db.query(text_write(&["one"]))
        .await
        .expect("the limit itself is admitted");
    let error = db
        .query(text_write(&["two"]))
        .await
        .expect_err("a second member saturates the blocked build");
    assert!(
        matches!(
            error,
            HelixDbError::IndexBuildBlocked {
                resource: IndexBackpressureResource::PendingMembers,
                requested: 2,
                limit: 1,
                ..
            }
        ),
        "{error}"
    );
    assert!(
        error
            .to_string()
            .contains(&operation_id.as_uuid().to_string()),
        "{error}"
    );
    assert_eq!(db.index_operation_queue_stats().pending_operations, 1);
    db.close().await.expect("fixture closes");
}

/// A reader owns neither the ledger nor a publisher.
#[tokio::test]
async fn reader_handles_own_no_queue_state() {
    let token = ProcessLocalDatabaseToken::new("queue-reader").expect("token");
    let source = || HelixDbSource::InMemoryToken {
        token: token.clone(),
    };
    HelixDB::open_for_server(source(), DbConfig::new())
        .await
        .expect("writer initializes")
        .close()
        .await
        .expect("writer closes");
    let reader = HelixDB::open_reader_for_server(source(), DbConfig::new())
        .await
        .expect("reader opens");
    assert_eq!(reader.index_operation_queue_stats(), Default::default());
    assert_eq!(
        reader.index_operation_publication_lag(),
        PublicationLagHistogram::default()
    );
    let error = reader
        .publish_index_queues_for_lifecycle_testing()
        .await
        .expect_err("readers do not publish");
    assert!(
        matches!(error, HelixDbError::WriterModeRequired { .. }),
        "{error}"
    );
    reader.close().await.expect("reader closes");
}

/// One read request ranking documents near the origin `searches` times.
fn vector_searches(searches: usize, consistency: SearchConsistency) -> QueryRequest {
    let names = (0..searches)
        .map(|index| format!("hits_{index}"))
        .collect::<Vec<_>>();
    let read = names.iter().fold(batch::read_batch(), |read, name| {
        read.var_as(
            name,
            traversal::g().vector_search_nodes(LABEL, EMBEDDING, vec![0.0, 0.0], 10, None),
        )
    });
    QueryRequest::read(read.returning(names))
        .with_search_consistency(consistency)
        .expect("read requests accept any consistency")
}

/// One write inserting a document at each of `positions`, then ranking
/// documents.
fn insert_and_search(positions: &[f32]) -> QueryRequest {
    let write =
        positions
            .iter()
            .enumerate()
            .fold(batch::write_batch(), |write, (index, position)| {
                write.var_as(
                    &format!("created_{index}"),
                    traversal::g().add_n(
                        LABEL,
                        vec![(EMBEDDING, PropertyInput::from(vec![*position, 0.0]))],
                    ),
                )
            });
    QueryRequest::write(
        write
            .var_as(
                "hits",
                traversal::g().vector_search_nodes(LABEL, EMBEDDING, vec![0.0, 0.0], 10, None),
            )
            .returning(["hits"]),
    )
}

fn hit_count(result: &serde_json::Value, name: &str) -> usize {
    result[name].as_array().map_or(0, Vec::len)
}

/// Strong vector searches, in read and write requests, fail with retryable
/// `pending_vector_bytes` backpressure while committed pending work exceeds
/// the configured bound, and transports classify it as backpressure.
/// Eventual searches keep answering, a write's own changes never count, and
/// publication clears the condition.
#[tokio::test]
async fn strong_vector_searches_past_their_bound_fail_until_publication() {
    let name = "queue-strong-vector-bound";
    let store = fixture(name, vec![vector_definition()]).await;
    let db = open(
        name,
        &store,
        IndexOperationQueueTuning::default(),
        LifecycleTestScheduling::Explicit,
    )
    .await;
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as(
                "first",
                traversal::g().add_n(
                    LABEL,
                    vec![(EMBEDDING, PropertyInput::from(vec![1.0_f32, 0.0]))],
                ),
            )
            .var_as(
                "second",
                traversal::g().add_n(
                    LABEL,
                    vec![(EMBEDDING, PropertyInput::from(vec![2.0_f32, 0.0]))],
                ),
            ),
    ))
    .await
    .expect("documents queue");
    // Two inserts and nothing they supersede: every retained byte is one
    // entity's latest operation. Admission charges each its encoded size
    // plus a fixed overhead; the strong bound counts only the encoded size.
    let pending = db.index_operation_queue_stats().retained_bytes
        - 2 * IndexOperationQueueTuning::OPERATION_OVERHEAD_BYTES;
    db.close().await.expect("fixture closes");

    let tuning = IndexOperationQueueTuning::default()
        .with_strong_vector_search_max_pending_bytes(nonzero(pending - 1));
    assert_eq!(
        tuning.strong_vector_search_max_pending_bytes().get(),
        pending - 1
    );
    assert_eq!(
        IndexOperationQueueTuning::default().strong_vector_search_max_pending_bytes(),
        IndexOperationQueueTuning::default().max_retained_bytes(),
        "by default the bound is the retained-byte ceiling"
    );
    let db = Arc::new(open(name, &store, tuning, LifecycleTestScheduling::Explicit).await);
    let error = db
        .query(vector_searches(3, SearchConsistency::Strong))
        .await
        .expect_err("committed work past the bound");
    assert!(
        matches!(
            error,
            HelixDbError::IndexBackpressure {
                resource: IndexBackpressureResource::PendingVectorBytes,
                requested,
                limit,
                ..
            } if requested == pending && limit == pending - 1
        ),
        "{error}"
    );
    assert!(error.is_index_backpressure());
    assert_eq!(error.error_code(), QueryErrorCode::IndexBackpressure);
    assert!(
        error.to_string().contains("pending_vector_bytes"),
        "{error}"
    );
    let error = HelixQueryService::new(Arc::clone(&db))
        .execute_query(vector_searches(1, SearchConsistency::Strong))
        .await
        .expect_err("still past the bound");
    assert_eq!(error.classify(), QueryFailureClass::Backpressure);

    let eventual = db
        .query(vector_searches(2, SearchConsistency::Eventual))
        .await
        .expect("eventual searches keep their own budget");
    assert_eq!(
        (
            hit_count(&eventual, "hits_0"),
            hit_count(&eventual, "hits_1")
        ),
        (2, 2)
    );
    let error = db
        .query(insert_and_search(&[3.0]))
        .await
        .expect_err("a write's search sees the same committed work");
    assert!(error.is_index_backpressure(), "{error}");
    assert_eq!(
        document_count(&db).await,
        2,
        "the rejected write rolled back"
    );

    assert_eq!(
        db.publish_index_queues_for_lifecycle_testing()
            .await
            .expect("publication drains"),
        2
    );
    let strong = db
        .query(vector_searches(3, SearchConsistency::Strong))
        .await
        .expect("nothing is pending");
    assert_eq!(hit_count(&strong, "hits_2"), 2);
    // Its own three inserts alone exceed the bound, and never count.
    let written = db
        .query(insert_and_search(&[3.0, 4.0, 5.0]))
        .await
        .expect("a write's own changes never count");
    assert_eq!(hit_count(&written, "hits"), 5);
    db.close().await.expect("fixture closes");
}

/// A hybrid search of documents near the origin matching `graph`.
fn hybrid_search() -> traversal::Traversal<traversal::OnNodes> {
    traversal::g().hybrid_search_nodes(
        LABEL,
        HybridVectorArm::new(EMBEDDING, vec![0.0, 0.0], 5),
        HybridTextArm::new(BODY, "graph", 5),
        10,
        RrfK::DEFAULT,
        None,
    )
}

/// One read request at `consistency` running [`hybrid_search`] alone.
fn hybrid_only(consistency: SearchConsistency) -> QueryRequest {
    QueryRequest::read(
        batch::read_batch()
            .var_as("hybrid", hybrid_search())
            .returning(["hybrid"]),
    )
    .with_search_consistency(consistency)
    .expect("read requests accept any consistency")
}

/// One read request at `consistency` running [`hybrid_search`] and the two
/// single searches it fuses.
fn hybrid_and_arms(consistency: SearchConsistency) -> QueryRequest {
    QueryRequest::read(
        batch::read_batch()
            .var_as("hybrid", hybrid_search())
            .var_as(
                "vector",
                traversal::g().vector_search_nodes(LABEL, EMBEDDING, vec![0.0, 0.0], 5, None),
            )
            .var_as(
                "text",
                traversal::g().text_search_nodes(LABEL, BODY, "graph", 5, None),
            )
            .returning(["hybrid", "vector", "text"]),
    )
    .with_search_consistency(consistency)
    .expect("read requests accept any consistency")
}

/// The IDs a hybrid search over `result`'s `vector` and `text` rows returns:
/// each scores `1 / (60 + rank)` per arm that ranks it, best first, ties by
/// ID.
fn fused_ids(result: &serde_json::Value) -> Vec<u64> {
    let mut scores = std::collections::BTreeMap::<u64, f64>::new();
    for arm in ["vector", "text"] {
        let rows = result[arm]
            .as_array()
            .unwrap_or_else(|| panic!("{arm} rows: {result}"));
        for (row, rank) in rows.iter().zip(1_u32..) {
            let id = row["$id"].as_u64().expect("row ID");
            *scores.entry(id).or_default() += 1.0 / f64::from(60 + rank);
        }
    }
    let mut fused = scores.into_iter().collect::<Vec<_>>();
    fused.sort_by(|(left_id, left), (right_id, right)| {
        right.total_cmp(left).then(left_id.cmp(right_id))
    });
    fused.into_iter().map(|(id, _)| id).collect()
}

/// The hybrid IDs of `result`, asserted to be the fusion of its arms.
fn hybrid_ids(result: &serde_json::Value) -> Vec<u64> {
    let hybrid = result["hybrid"]
        .as_array()
        .unwrap_or_else(|| panic!("hybrid rows: {result}"))
        .iter()
        .map(|row| row["$id"].as_u64().expect("row ID"))
        .collect::<Vec<_>>();
    assert_eq!(hybrid, fused_ids(result), "{result}");
    hybrid
}

/// Strong hybrid searches overlay every queued write in both arms. Past
/// either arm's strong bound they fail, in read and write requests, with that
/// arm's retryable backpressure, the vector arm's when both are past, every
/// time. Eventual hybrid searches keep answering, and publication clears the
/// condition.
#[tokio::test]
async fn strong_hybrid_searches_fail_with_the_backpressure_of_the_arm_past_its_bound() {
    use IndexBackpressureResource::{PendingTextAnalysisBytes, PendingVectorBytes};
    let name = "queue-strong-hybrid-bounds";
    let store = fixture(name, vec![vector_definition(), text_definition()]).await;
    let db = open(
        name,
        &store,
        IndexOperationQueueTuning::default(),
        LifecycleTestScheduling::Explicit,
    )
    .await;
    let doc = |body: &str, position: f32| {
        traversal::g().add_n(
            LABEL,
            vec![
                (BODY, PropertyInput::from(body.to_owned())),
                (EMBEDDING, PropertyInput::from(vec![position, 0.0])),
            ],
        )
    };
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as("first", doc("graph databases", 1.0))
            .var_as("second", doc("vector search", 2.0))
            .var_as("third", doc("graph graph graph", 3.0)),
    ))
    .await
    .expect("documents queue");
    assert!(db.index_operation_queue_stats().pending_operations > 0);
    let queued = db
        .query(hybrid_and_arms(SearchConsistency::Strong))
        .await
        .expect("strong reads overlay queued writes");
    let expected = hybrid_ids(&queued);
    assert_eq!(expected.len(), 3, "{queued}");
    // Both arms overlay the queue: every queued vector, and both queued
    // `graph` bodies.
    assert_eq!(
        queued["vector"].as_array().map(Vec::len),
        Some(3),
        "{queued}"
    );
    assert_eq!(queued["text"].as_array().map(Vec::len), Some(2), "{queued}");
    db.close().await.expect("fixture closes");

    let one_byte = nonzero(1);
    let tuning = IndexOperationQueueTuning::default;
    for (shape, tuning, resource) in [
        (
            "vector",
            tuning().with_strong_vector_search_max_pending_bytes(one_byte),
            PendingVectorBytes,
        ),
        (
            "text",
            tuning().with_strong_text_search_max_analysis_bytes(one_byte),
            PendingTextAnalysisBytes,
        ),
        (
            "both",
            tuning()
                .with_strong_vector_search_max_pending_bytes(one_byte)
                .with_strong_text_search_max_analysis_bytes(one_byte),
            PendingVectorBytes,
        ),
    ] {
        let db = Arc::new(open(name, &store, tuning, LifecycleTestScheduling::Explicit).await);
        for _ in 0..20 {
            let error = db
                .query(hybrid_only(SearchConsistency::Strong))
                .await
                .expect_err("an arm past its bound fails the read");
            assert!(
                matches!(
                    error,
                    HelixDbError::IndexBackpressure { resource: found, .. } if found == resource
                ),
                "{shape}: {error}"
            );
            assert_eq!(error.error_code(), QueryErrorCode::IndexBackpressure);
        }
        let error = HelixQueryService::new(Arc::clone(&db))
            .execute_query(hybrid_only(SearchConsistency::Strong))
            .await
            .expect_err("still past the bound");
        assert_eq!(error.classify(), QueryFailureClass::Backpressure, "{shape}");

        // A write's own changes never count toward either bound; only the
        // committed queue fails it.
        let error = db
            .query(QueryRequest::write(
                batch::write_batch()
                    .var_as(
                        "created",
                        traversal::g().add_n(
                            LABEL,
                            vec![(EMBEDDING, PropertyInput::from(vec![0.5_f32, 0.0]))],
                        ),
                    )
                    .var_as("hits", hybrid_search())
                    .returning(["hits"]),
            ))
            .await
            .expect_err("a write's hybrid search sees the same committed work");
        assert!(
            matches!(
                error,
                HelixDbError::IndexBackpressure { resource: found, .. } if found == resource
            ),
            "{shape}: {error}"
        );
        assert_eq!(
            document_count(&db).await,
            3,
            "{shape}: the write rolled back"
        );

        let eventual = db
            .query(hybrid_and_arms(SearchConsistency::Eventual))
            .await
            .expect("eventual hybrid searches keep answering");
        assert_eq!(hybrid_ids(&eventual), expected, "{shape}");
        db.close().await.expect("fixture closes");
    }

    let db = open(
        name,
        &store,
        tuning()
            .with_strong_vector_search_max_pending_bytes(one_byte)
            .with_strong_text_search_max_analysis_bytes(one_byte),
        LifecycleTestScheduling::Explicit,
    )
    .await;
    assert!(
        db.publish_index_queues_for_lifecycle_testing()
            .await
            .expect("publication drains")
            > 0
    );
    assert_eq!(db.index_operation_queue_stats().pending_operations, 0);
    let published = db
        .query(hybrid_and_arms(SearchConsistency::Strong))
        .await
        .expect("nothing is pending");
    assert_eq!(hybrid_ids(&published), expected);
    db.close().await.expect("fixture closes");
}

/// Creates `definitions` through an automatically scheduled writer, waits
/// for each to activate, and closes it.
async fn fixture(
    name: &str,
    definitions: Vec<ValidatedDynamicIndexDefinition>,
) -> Arc<dyn ObjectStore> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let db = open(
        name,
        &store,
        IndexOperationQueueTuning::default(),
        LifecycleTestScheduling::Automatic,
    )
    .await;
    for definition in definitions {
        let receipt = LifecycleTestController::new()
            .create_index(
                &db,
                DataScope::LegacyUnscoped,
                definition,
                ir::IndexCreateMode::ErrorIfExists,
            )
            .await
            .expect("create is accepted");
        let IndexDdlReceipt::Accepted { operation_id, .. } = receipt else {
            panic!("a new definition starts a build: {receipt:?}");
        };
        let started = Instant::now();
        loop {
            let status = operation_status(&db, operation_id).await;
            if matches!(status, IndexOperationStatus::Succeeded { .. }) {
                break;
            }
            assert!(
                started.elapsed() < OPERATION_TIMEOUT && !is_terminal(&status),
                "fixture build did not activate: {status:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    db.close().await.expect("fixture writer closes");
    store
}

async fn open(
    name: &str,
    store: &Arc<dyn ObjectStore>,
    tuning: IndexOperationQueueTuning,
    scheduling: LifecycleTestScheduling,
) -> HelixDB {
    HelixDB::open_with_object_store_for_index_lifecycle_testing(
        name,
        Arc::clone(store),
        DbConfig::new().with_index_operation_queue_tuning(tuning),
        scheduling,
    )
    .await
    .expect("queue fixture opens")
}

/// Steps one operation through its production driver until it terminates,
/// advancing a logical clock past any persisted retry deadline.
async fn drive(db: &HelixDB, operation_id: IndexOperationId) -> IndexOperationStatus {
    let controller = LifecycleTestController::new();
    let target = LifecycleWorkTarget::Operation {
        scope: DataScope::LegacyUnscoped,
        operation_id,
    };
    let start = u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock is after the epoch")
            .as_millis(),
    )
    .expect("milliseconds fit u64");
    for turn in 0..4_096_u64 {
        let status = operation_status(db, operation_id).await;
        if is_terminal(&status) {
            return status;
        }
        controller
            .advance_at_unix_millis(db, target, start + turn * 60_000)
            .await
            .expect("lifecycle step runs");
    }
    panic!("operation did not terminate");
}

async fn operation_status(db: &HelixDB, operation_id: IndexOperationId) -> IndexOperationStatus {
    db.get_index_operation(DataScope::LegacyUnscoped, operation_id)
        .await
        .expect("operation status reads")
}

const fn is_terminal(status: &IndexOperationStatus) -> bool {
    matches!(
        status,
        IndexOperationStatus::Succeeded { .. }
            | IndexOperationStatus::Blocked { .. }
            | IndexOperationStatus::Aborted { .. }
    )
}

/// One write creating a text document per body.
fn text_write(bodies: &[&str]) -> QueryRequest {
    QueryRequest::write(bodies.iter().enumerate().fold(
        batch::write_batch(),
        |write, (index, body)| {
            write.var_as(
                &format!("created_{index}"),
                traversal::g().add_n(LABEL, vec![(BODY, PropertyInput::from(body.to_string()))]),
            )
        },
    ))
}

async fn document_count(db: &HelixDB) -> u64 {
    db.query(QueryRequest::read(
        batch::read_batch()
            .var_as("count", traversal::g().n(NodeRef::all()).count())
            .returning(["count"]),
    ))
    .await
    .expect("count reads")["count"]
        .as_u64()
        .expect("count is an integer")
}

fn created_id(created: serde_json::Value) -> u64 {
    created["created"][0]["$id"]
        .as_u64()
        .expect("created node ID")
}

fn text_definition() -> ValidatedDynamicIndexDefinition {
    ValidatedDynamicIndexDefinition::try_from(
        TextIndexDefinition::new_node(LABEL, BODY).expect("text definition validates"),
    )
    .expect("text definition converts")
}

fn vector_definition() -> ValidatedDynamicIndexDefinition {
    ValidatedDynamicIndexDefinition::try_from(
        VectorIndexDefinition::new_node(LABEL, EMBEDDING, 2, VectorDistanceMetric::Euclidean)
            .expect("vector definition validates"),
    )
    .expect("vector definition converts")
}

fn nonzero(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("nonzero limit")
}
