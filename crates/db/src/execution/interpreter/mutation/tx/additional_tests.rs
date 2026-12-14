use crate::transaction::Mutation;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use helix_planner::context;

use super::super::super::test_support;
use super::*;

/// Writes one typed row so the request has a real SlateDB commit sequence.
fn stage_storage_write(active: &ActiveWriteTx, value: &'static [u8]) {
    let key = crate::encoding::v2::keys::DataKey::Data {
        scope: crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
        kind: crate::encoding::v2::keys::DataKeyKind::NodeProperty(
            crate::encoding::v2::keys::NodePropertyKey::new(99),
        ),
    }
    .to_bytes();
    active.txn.put(key, Bytes::from_static(value)).unwrap();
}

#[tokio::test]
async fn prepared_catalog_authority_covers_write_open_then_mutation_commit() {
    let db = Arc::new(test_support::open_db("mutation-catalog-authority-transfer").await);
    let scope = crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped;
    let prepared = db
        .planner_context_scoped_prepared(context::ParamBindings::default(), scope)
        .await
        .unwrap();
    let mut context = ExecutionContext::new_scoped_controlled_with_catalog_freshness(
        db.as_ref(),
        context::ParamBindings::default(),
        scope,
        crate::execution_control::ExecutionControl::unlimited(),
        PendingCatalogFreshness::Prepared(prepared.into_catalog_proof()),
    );

    let catalog_change = {
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            let permit = db
                .inner
                .index_scope_gates
                .catalog_change_permit(scope)
                .await;
            drop(permit);
        })
    };
    tokio::task::yield_now().await;
    assert!(
        !catalog_change.is_finished(),
        "planning proof must exclude canonical catalog changes"
    );

    let (transaction, index_context) =
        tokio::time::timeout(Duration::from_secs(5), context.begin_write_tx())
            .await
            .expect("prepared write view opens while catalog change waits")
            .unwrap();
    tokio::time::timeout(Duration::from_secs(5), catalog_change)
        .await
        .expect("write open releases planning-only catalog authority")
        .expect("catalog-change waiter joins");

    let lifecycle = {
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            let permit = db.inner.index_scope_gates.lifecycle_permit(scope).await;
            drop(permit);
        })
    };
    tokio::task::yield_now().await;
    assert!(
        !lifecycle.is_finished(),
        "opened mutation view must exclude Active publication"
    );

    drop(transaction);
    drop(index_context);
    tokio::time::timeout(Duration::from_secs(5), lifecycle)
        .await
        .expect("aborting the graph view releases mutation authority")
        .expect("lifecycle waiter joins");
    drop(context);
    Arc::try_unwrap(db)
        .unwrap_or_else(|_| panic!("test owns the only database reference"))
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn overlapping_refresh_keeps_prepared_catalog_until_write_snapshot_opens() {
    use crate::config::{TextAnalyzerKind, TextIndexDefinition, VectorIndexDefinition};
    use crate::encoding::v2::keys::ManagedIndexKey;
    use crate::encoding::v2::keys::ScopedKey;
    use crate::encoding::v2::values::encode_index_record;
    use crate::index_lifecycle::{
        ActiveIndexHandle, IndexGenerationId, IndexId, IndexOperationId, IndexRecordV2,
        IndexRevision, IndexStateTransition, PhysicalGeneration, ValidatedDynamicIndexDefinition,
        VectorGenerationDescriptor, VectorPhysicalIndexId, VectorPhysicalLayout,
    };
    use crate::search::vector::VectorDistanceMetric;

    let db = Arc::new(test_support::open_db("mutation-recreated-catalog-settings").await);
    let scope = crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped;
    let old_vector = ValidatedDynamicIndexDefinition::try_from(
        VectorIndexDefinition::new_node("Document", "embedding", 3, VectorDistanceMetric::Cosine)
            .unwrap(),
    )
    .unwrap();
    let new_vector = ValidatedDynamicIndexDefinition::try_from(
        VectorIndexDefinition::new_node(
            "Document",
            "embedding",
            4,
            VectorDistanceMetric::Euclidean,
        )
        .unwrap(),
    )
    .unwrap();
    let old_text = ValidatedDynamicIndexDefinition::try_from(
        TextIndexDefinition::new_node("Document", "body").unwrap(),
    )
    .unwrap();
    let new_text = ValidatedDynamicIndexDefinition::try_from(
        TextIndexDefinition::new_node("Document", "body")
            .unwrap()
            .with_analyzer(TextAnalyzerKind::StandardStemEn)
            .with_positions_enabled(true),
    )
    .unwrap();
    let active_record = |index_id: u64,
                         generation: u64,
                         revision: u64,
                         definition: ValidatedDynamicIndexDefinition| {
        let generation = IndexGenerationId::new(generation).unwrap();
        let physical = match &definition {
            ValidatedDynamicIndexDefinition::Vector(definition) => PhysicalGeneration::Vector {
                generation,
                layout: VectorPhysicalLayout::Unpartitioned {
                    physical_index_id: VectorPhysicalIndexId::new(
                        index_id + generation.get() + 100,
                    )
                    .unwrap(),
                },
                descriptor: VectorGenerationDescriptor::for_definition(definition),
            },
            ValidatedDynamicIndexDefinition::Text(_) => PhysicalGeneration::Text { generation },
            ValidatedDynamicIndexDefinition::Secondary(_)
            | ValidatedDynamicIndexDefinition::Substring(_) => {
                panic!("fixture only builds vector and text records")
            }
        };
        IndexRecordV2::building(
            IndexId::new(index_id).unwrap(),
            definition,
            IndexRevision::new(revision).unwrap(),
            physical,
            IndexOperationId::new_v4(),
        )
        .unwrap()
        .transition(IndexStateTransition::Activate)
        .unwrap()
    };
    let old_records = [
        active_record(1, 1, 1, old_vector),
        active_record(2, 1, 1, old_text),
    ];
    let new_records = [
        active_record(1, 2, 3, new_vector),
        active_record(2, 2, 3, new_text),
    ];

    let seed = db
        .inner_db()
        .begin(slatedb::IsolationLevel::SerializableSnapshot)
        .unwrap();
    for record in &old_records {
        seed.put(
            ManagedIndexKey::Data {
                scope,
                kind: ScopedKey::index_record(record.identity().clone()),
            }
            .to_bytes(),
            encode_index_record(record),
        )
        .unwrap();
    }
    seed.commit().await.unwrap();
    db.refresh_runtime_catalog(scope).await.unwrap();

    let prepared = db
        .planner_context_scoped_prepared(context::ParamBindings::default(), scope)
        .await
        .unwrap();
    db.refresh_runtime_catalog(scope)
        .await
        .expect("an overlapping in-memory refresh succeeds");
    let mut context = ExecutionContext::new_scoped_controlled_with_catalog_freshness(
        db.as_ref(),
        context::ParamBindings::default(),
        scope,
        crate::execution_control::ExecutionControl::unlimited(),
        PendingCatalogFreshness::Prepared(prepared.into_catalog_proof()),
    );

    let lifecycle = {
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            let permit = db.inner.index_scope_gates.lifecycle_permit(scope).await;
            let transaction = db
                .inner_db()
                .begin(slatedb::IsolationLevel::SerializableSnapshot)
                .unwrap();
            for record in &new_records {
                transaction
                    .put(
                        ManagedIndexKey::Data {
                            scope,
                            kind: ScopedKey::index_record(record.identity().clone()),
                        }
                        .to_bytes(),
                        encode_index_record(record),
                    )
                    .unwrap();
            }
            transaction.commit().await.unwrap();
            db.refresh_runtime_catalog(scope).await.unwrap();
            drop(permit);
        })
    };
    tokio::task::yield_now().await;
    assert!(
        !lifecycle.is_finished(),
        "prepared planning authority must block lifecycle publication"
    );

    let (transaction, index_context) =
        tokio::time::timeout(Duration::from_secs(5), context.begin_write_tx())
            .await
            .expect("write snapshot opens under the prepared catalog gate")
            .unwrap();
    assert!(index_context.active_generations().iter().any(|handle| {
        matches!(
            handle,
            ActiveIndexHandle::Vector {
                generation,
                definition,
                ..
            } if generation.get() == 1
                && definition.dimension() == 3
                && definition.metric() == VectorDistanceMetric::Cosine
        )
    }));
    assert!(index_context.active_generations().iter().any(|handle| {
        matches!(
            handle,
            ActiveIndexHandle::Text {
                generation,
                definition,
                ..
            } if generation.get() == 1
                && definition.analyzer() == TextAnalyzerKind::Standard
                && !definition.positions_enabled()
        )
    }));
    assert!(
        !lifecycle.is_finished(),
        "the transaction-owned mutation catalog must retain publication authority"
    );

    drop(transaction);
    drop(index_context);
    tokio::time::timeout(Duration::from_secs(5), lifecycle)
        .await
        .expect("queued lifecycle publication finishes after the write closes")
        .expect("lifecycle task joins");
    drop(context);
    Arc::try_unwrap(db)
        .unwrap_or_else(|_| panic!("test owns the only database reference"))
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn commit_and_cache_finalization_are_not_cancelled_after_commit_boundary() {
    let db = test_support::open_db("mutation-deadline-after-commit-start").await;
    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    context.enable_request_write_scope().await.unwrap();
    let key = crate::encoding::keys::DataKey::Data {
        scope: crate::encoding::keys::scope::DataScope::LegacyUnscoped,
        kind: crate::encoding::keys::DataKeyKind::NodeProperty(
            crate::encoding::keys::NodePropertyKey::new(100),
        ),
    }
    .to_bytes();
    context
        .active_write_tx()
        .unwrap()
        .txn
        .put(key.clone(), Bytes::from_static(b"committed"))
        .unwrap();
    context.execution_control =
        crate::execution_control::ExecutionControl::from_timeout(Duration::ZERO);

    context.commit_request_write_scope().await.unwrap();
    assert_eq!(
        db.inner_db().get(&key).await.unwrap(),
        Some(Bytes::from_static(b"committed"))
    );
}

/// Opens a database whose WAL uploads `gate` controls.
async fn gated_db(
    name: &str,
) -> (
    HelixDB,
    Arc<crate::search::vector::gated_wal::GatedWalStore>,
) {
    let gate = Arc::new(crate::search::vector::gated_wal::GatedWalStore::new());
    let db = test_support::open_db_with_object_store(
        name,
        Arc::clone(&gate) as Arc<dyn slatedb::object_store::ObjectStore>,
    )
    .await;
    (db, gate)
}

fn property_key(node: u64) -> Bytes {
    crate::encoding::keys::DataKey::Data {
        scope: crate::encoding::keys::scope::DataScope::LegacyUnscoped,
        kind: crate::encoding::keys::DataKeyKind::NodeProperty(
            crate::encoding::keys::NodePropertyKey::new(node),
        ),
    }
    .to_bytes()
}

/// Commits one row through a request context with `durability`, waiting
/// at most `limit` for it to become durable.
async fn commit_row(
    db: &HelixDB,
    node: u64,
    durability: CommitDurability,
    limit: Duration,
) -> Result<()> {
    let mut context = ExecutionContext::new(db, context::ParamBindings::default());
    context.commit_durability = durability;
    context.durable_wait_limit = limit;
    context.enable_request_write_scope().await?;
    context
        .active_write_tx()
        .expect("the write scope is open")
        .txn
        .put(property_key(node), Bytes::from_static(b"row"))?;
    context.commit_request_write_scope().await
}

/// A durable write whose WAL never uploads fails with a timeout once its
/// durable wait limit passes, rather than waiting for storage forever. Its
/// commit is applied, so it becomes durable once uploads resume.
#[tokio::test]
async fn a_durable_write_stops_waiting_for_a_stuck_wal_at_its_limit() {
    use crate::search::vector::gated_wal::WalUploads;
    let (db, gate) = gated_db("durable-write-stuck-wal").await;
    gate.uploads.send_replace(WalUploads::Held);
    let error = tokio::time::timeout(
        Duration::from_secs(10),
        commit_row(
            &db,
            1,
            CommitDurability::Durable,
            Duration::from_millis(200),
        ),
    )
    .await
    .expect("the limit ends the wait")
    .expect_err("a WAL that never uploads cannot make the write durable");
    assert!(
        matches!(error, HelixDbError::QueryDeadlineExceeded),
        "{error}"
    );
    assert!(
        !error.error_code().failure_class().rejects_before_commit(),
        "a timeout after the commit leaves the caller to reconcile"
    );
    assert_eq!(
        db.inner_db().get(property_key(1)).await.unwrap(),
        Some(Bytes::from_static(b"row")),
        "the commit is applied"
    );
    gate.uploads.send_replace(WalUploads::Open);
    let sequence = db.inner_db().snapshot().unwrap().seq();
    tokio::time::timeout(
        Duration::from_secs(10),
        crate::transaction::await_durable_through(&db.inner_db(), sequence),
    )
    .await
    .expect("the write becomes durable once uploads resume")
    .unwrap();
    db.close().await.unwrap();
}

/// An applied write never waits for its WAL, so a stuck upload cannot
/// delay it.
#[tokio::test]
async fn an_applied_write_returns_while_its_wal_is_stuck() {
    use crate::search::vector::gated_wal::WalUploads;
    let (db, gate) = gated_db("applied-write-stuck-wal").await;
    gate.uploads.send_replace(WalUploads::Held);
    tokio::time::timeout(
        Duration::from_secs(10),
        commit_row(&db, 1, CommitDurability::Applied, Duration::from_millis(1)),
    )
    .await
    .expect("an applied write does not wait")
    .expect("an applied write commits");
    gate.uploads.send_replace(WalUploads::Open);
    db.close().await.unwrap();
}

/// A durable write with nothing to write rests on the applied writes its
/// snapshot saw. With their WAL stuck, it stops at its durable wait limit
/// even without a request deadline, and at an earlier request deadline.
#[tokio::test]
async fn a_durable_no_op_stops_waiting_for_a_stuck_wal_at_its_limit() {
    use crate::search::vector::gated_wal::WalUploads;
    let (db, gate) = gated_db("durable-no-op-stuck-wal").await;
    gate.uploads.send_replace(WalUploads::Held);
    commit_row(&db, 1, CommitDurability::Applied, Duration::ZERO)
        .await
        .expect("an applied write commits");
    let no_op = |limit, control| {
        let db = &db;
        async move {
            let mut context = ExecutionContext::new(db, context::ParamBindings::default());
            context.durable_wait_limit = limit;
            context.execution_control = control;
            context.enable_request_write_scope().await?;
            context.commit_request_write_scope().await
        }
    };
    for (case, limit, control) in [
        (
            "durable wait limit",
            Duration::from_millis(200),
            crate::execution_control::ExecutionControl::unlimited(),
        ),
        (
            "request deadline",
            Duration::from_secs(60),
            crate::execution_control::ExecutionControl::from_timeout(Duration::from_millis(200)),
        ),
    ] {
        let error = tokio::time::timeout(Duration::from_secs(10), no_op(limit, control))
            .await
            .unwrap_or_else(|_| panic!("{case}: the wait ends"))
            .expect_err("the observed write cannot become durable");
        assert!(
            matches!(error, HelixDbError::QueryDeadlineExceeded),
            "{case}: {error}"
        );
    }
    gate.uploads.send_replace(WalUploads::Open);
    tokio::time::timeout(
        Duration::from_secs(10),
        no_op(
            Duration::from_secs(60),
            crate::execution_control::ExecutionControl::unlimited(),
        ),
    )
    .await
    .expect("the no-op returns once uploads resume")
    .expect("the observed write becomes durable");
    db.close().await.unwrap();
}

#[tokio::test]
async fn abort_discards_staged_storage() {
    let db = test_support::open_db("mutation-request-abort").await;
    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    context.enable_request_write_scope().await.unwrap();
    stage_storage_write(context.active_write_tx().unwrap(), b"aborted");

    context.abort_request_write_scope();
    let key = crate::encoding::keys::DataKey::Data {
        scope: crate::encoding::keys::scope::DataScope::LegacyUnscoped,
        kind: crate::encoding::keys::DataKeyKind::NodeProperty(
            crate::encoding::keys::NodePropertyKey::new(99),
        ),
    }
    .to_bytes();
    assert!(db.inner_db().get(key).await.unwrap().is_none());
}

#[tokio::test]
async fn dropped_request_context_rolls_back_staged_storage() {
    let db = test_support::open_db("mutation-request-context-drop").await;
    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    context.enable_request_write_scope().await.unwrap();
    let active = context.active_write_tx().unwrap();
    stage_storage_write(active, b"cancelled");

    drop(context);

    let key = crate::encoding::keys::DataKey::Data {
        scope: crate::encoding::keys::scope::DataScope::LegacyUnscoped,
        kind: crate::encoding::keys::DataKeyKind::NodeProperty(
            crate::encoding::keys::NodePropertyKey::new(99),
        ),
    }
    .to_bytes();
    assert!(db.inner_db().get(key).await.unwrap().is_none());
}

#[tokio::test]
async fn mutation_scope_projects_canonical_active_definitions() {
    use crate::config::SecondaryIndexDefinition;
    use crate::encoding::v2::keys::ManagedIndexKey;
    use crate::encoding::v2::keys::ScopedKey;
    use crate::encoding::v2::values::encode_index_record;
    use crate::index_lifecycle::{
        IndexGenerationId, IndexId, IndexOperationId, IndexRecordV2, IndexRevision,
        IndexStateTransition, PhysicalGeneration, ValidatedDynamicIndexDefinition,
    };

    let db = test_support::open_db("mutation-configured-catalog-authority").await;
    let scope = crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped;
    let definition = ValidatedDynamicIndexDefinition::try_from(
        SecondaryIndexDefinition::node_equality("User", "email").unwrap(),
    )
    .unwrap();
    let active = IndexRecordV2::building(
        IndexId::initial(),
        definition,
        IndexRevision::initial(),
        PhysicalGeneration::Secondary {
            generation: IndexGenerationId::initial(),
        },
        IndexOperationId::new_v4(),
    )
    .unwrap()
    .transition(IndexStateTransition::Activate)
    .unwrap();
    // Publish like a real activation, under the scope's exclusive
    // lifecycle permit, so cached planning catalogs observe it.
    let publication = db.inner.index_scope_gates.lifecycle_permit(scope).await;
    db.inner_db()
        .put(
            ManagedIndexKey::Data {
                scope,
                kind: ScopedKey::index_record(active.identity().clone()),
            }
            .to_bytes(),
            encode_index_record(&active),
        )
        .await
        .unwrap();
    drop(publication);

    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    context.enable_request_write_scope().await.unwrap();
    context.active_write_tx().unwrap();
    let property = crate::config::scoped_secondary_index_property("User", "email");
    assert!(db
        .runtime_config_snapshot_loaded(scope)
        .contains_node_equality_scoped(&property));
    context.abort_request_write_scope();
    db.close().await.unwrap();
}

#[tokio::test]
async fn vector_drop_racing_graph_commit_returns_stale_generation() {
    use slatedb::object_store::memory::InMemory;
    use slatedb::object_store::ObjectStore;

    use crate::config::VectorIndexDefinition;
    use crate::encoding::v2::keys::{DataKey as GraphKey, DataKeyKind};
    use crate::encoding::v2::keys::{ManagedIndexKey, ScopedKey};
    use crate::encoding::v2::values::encode_index_record;
    use crate::index_lifecycle::{
        IndexGenerationId, IndexOperationId, IndexRecordV2, IndexRevision, IndexStateTransition,
        PhysicalGeneration, ValidatedDynamicIndexDefinition, ValidatedVectorIndexDefinition,
        VectorGenerationDescriptor, VectorPhysicalLayout,
    };
    use crate::search::vector::VectorDistanceMetric;

    let runtime = VectorIndexDefinition::new_node(
        "Document",
        "embedding",
        3,
        VectorDistanceMetric::Euclidean,
    )
    .unwrap();
    let definition = ValidatedVectorIndexDefinition::try_from_runtime(&runtime).unwrap();
    let dynamic = ValidatedDynamicIndexDefinition::Vector(definition.clone());
    let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let raw = slatedb::Db::builder("mutation-vector-drop-conflict", Arc::clone(&object_store))
        .build()
        .await
        .unwrap();
    crate::migrations::startup::bootstrap_writer(&raw)
        .await
        .unwrap();
    let seed = raw
        .begin(slatedb::IsolationLevel::SerializableSnapshot)
        .unwrap();
    let index_id = crate::index_lifecycle::repository::allocate_index_id(&seed)
        .await
        .unwrap();
    let physical_index_id = crate::index_lifecycle::repository::allocate_vector_physical_id(&seed)
        .await
        .unwrap();
    let active = IndexRecordV2::building(
        index_id,
        dynamic,
        IndexRevision::initial(),
        PhysicalGeneration::Vector {
            generation: IndexGenerationId::initial(),
            layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
            descriptor: VectorGenerationDescriptor::for_definition(&definition),
        },
        IndexOperationId::new_v4(),
    )
    .unwrap()
    .transition(IndexStateTransition::Activate)
    .unwrap();
    seed.put(
        ManagedIndexKey::Data {
            scope: crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
            kind: ScopedKey::index_record(active.identity().clone()),
        }
        .to_bytes(),
        encode_index_record(&active),
    )
    .unwrap();
    seed.commit().await.unwrap();
    raw.close().await.unwrap();

    let db = crate::HelixDB::open_with_object_store_for_tests(
        "mutation-vector-drop-conflict",
        object_store,
    )
    .await
    .unwrap();
    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    context.enable_request_write_scope().await.unwrap();
    stage_storage_write(context.active_write_tx().unwrap(), b"must-abort");

    let dropping = active
        .transition(IndexStateTransition::BeginDrop {
            drop_operation_id: IndexOperationId::new_v4(),
        })
        .unwrap();
    db.inner_db()
        .put(
            ManagedIndexKey::Data {
                scope: crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
                kind: ScopedKey::index_record(dropping.identity().clone()),
            }
            .to_bytes(),
            encode_index_record(&dropping),
        )
        .await
        .unwrap();

    assert!(matches!(
        context.commit_request_write_scope().await,
        Err(HelixDbError::StaleIndexGeneration {
            index_id: stale_index_id,
            generation: 1,
            record_revision: 2,
        }) if stale_index_id == index_id.get()
    ));
    let staged_graph_key = GraphKey::Data {
        scope: crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
        kind: DataKeyKind::NodeProperty(crate::encoding::v2::keys::NodePropertyKey::new(99)),
    }
    .to_bytes();
    assert!(db.inner_db().get(staged_graph_key).await.unwrap().is_none());
    db.close().await.unwrap();
}

#[tokio::test]
async fn rejected_commit_submission_rolls_back_before_spawning() {
    for shutting_down in [false, true] {
        let db = test_support::open_db("commit-submission-rejected").await;
        let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
        context.enable_request_write_scope().await.unwrap();
        let row = crate::index_lifecycle::graph_mutation::CanonicalPropertyRow::new_with_budget(
            vec![crate::encoding::v2::values::property::Property::i64(
                "value", 1,
            )],
            None,
        )
        .unwrap();
        let entity = crate::index_lifecycle::graph_mutation::GraphEntity::node(99);
        let mut scope = context.take_or_begin_write_scope().await.unwrap();
        scope
            .index_context
            .stage_property_row(
                &scope.txn,
                context.tenant_scope,
                entity,
                Some(row.write_payload()),
                None,
            )
            .unwrap();
        drop(row);
        context.finish_write_scope(scope).await.unwrap();
        if shutting_down {
            db.inner.commit_completions.seal();
        } else {
            context.row_memory = Some(crate::query_resources::Budget::new(0));
        }
        let error = context.commit_request_write_scope().await.unwrap_err();
        assert!(matches!(
            (error, shutting_down),
            (HelixDbError::DatabaseClosed, true) | (HelixDbError::QueryMemoryLimitExceeded, false)
        ));
        assert!(db
            .inner_db()
            .get(entity.property_key(context.tenant_scope))
            .await
            .unwrap()
            .is_none());
        db.close().await.unwrap();
    }
}
