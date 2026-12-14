use std::num::NonZeroU64;
use std::sync::Arc;

use bytes::Bytes;
use helix_planner::context::ParamBindings;
use slatedb::object_store::memory::InMemory;

use super::*;
use crate::config::TextIndexDefinition;
use crate::encoding::keys::scope::DataScope;
use crate::encoding::v2::keys::ManagedIndexKey;
use crate::encoding::v2::keys::{
    IndexEntity, ScopedKey, TextEntityStateKey, TextManifestPageKey, TextManifestRootKey,
};
use crate::encoding::v2::values::{
    encode_index_record, encode_manifest_page, encode_manifest_root, encode_text_entity_state,
};
use crate::index_lifecycle::work::{
    BlobRef, SplitRef, TextEntityStateValue, TextManifestPageValue, TextManifestRootValue,
    TextPartition,
};
use crate::index_lifecycle::{
    IndexEntityId, IndexGenerationId, IndexOperationId, IndexRecordV2, IndexRevision,
    IndexStateTransition, PhysicalGeneration, TextLogicalVersion, TextManifestRevision,
    ValidatedDynamicIndexDefinition, ValidatedTextIndexDefinition,
};
use crate::search::text::TextDocumentInput;
use crate::search::vector::{VectorDimension, VectorGenerationIdentity, VectorIndex};

fn resolved_vector_generation(
    generation: ValidatedVectorGenerationHandle,
) -> ResolvedVectorGenerationHandle {
    ResolvedVectorGenerationHandle::for_storage_test(generation)
}

#[tokio::test]
async fn absent_managed_partition_returns_empty_without_physical_access() {
    let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
    let database = HelixDB::open_with_object_store_for_tests(
        "search-storage-absent-managed-partition",
        object_store,
    )
    .await
    .unwrap();
    let context = ExecutionContext::new(&database, ParamBindings::default());

    assert!(context
        .search_vector_index::<crate::search::vector::distance::Cosine>(
            &[1.0, 0.0],
            1,
            VectorSearchAuthority::AbsentManagedPartition,
        )
        .await
        .unwrap()
        .is_empty());
    assert!(context
        .load_text_manifest_root(TextSearchAuthority::AbsentManagedPartition)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn managed_text_search_streams_v2_pages_and_filters_state() {
    let runtime = TextIndexDefinition::new_node("Document", "body").unwrap();
    let canonical = ValidatedTextIndexDefinition::try_from_runtime(&runtime).unwrap();
    let database_name = "search-storage-managed-text";
    let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
    let database = HelixDB::open_with_object_store_and_config(
        database_name,
        Arc::clone(&object_store),
        crate::DbConfig::new(),
    )
    .await
    .unwrap();
    let documents = [(7, "rust planner"), (9, "rust storage")];
    let mut splits = Vec::new();
    for (entity_id, text) in documents {
        let documents = [TextDocumentInput::new(entity_id, text)];
        let unpublished = search::text::build_documents_as_split(&runtime, &documents)
            .unwrap()
            .unwrap();
        let (payload, split, pruning) = unpublished.into_parts();
        let uploaded =
            search::text::upload_blob(database.object_store(), database.path(), &payload)
                .await
                .unwrap();
        assert_eq!(uploaded, split.blob);
        splits.push(
            SplitRef::try_new(
                BlobRef::new(split.blob.sha256, split.blob.size_bytes),
                split.footer_offset,
                split.footer_len,
                split.hotcache_len,
                split.total_size_bytes,
                pruning,
            )
            .unwrap(),
        );
    }

    let transaction = database
        .inner_db()
        .begin(slatedb::IsolationLevel::SerializableSnapshot)
        .unwrap();
    let index_id = crate::index_lifecycle::repository::allocate_index_id(&transaction)
        .await
        .unwrap();
    let generation = IndexGenerationId::initial();
    let active = IndexRecordV2::building(
        index_id,
        ValidatedDynamicIndexDefinition::Text(canonical),
        IndexRevision::initial(),
        PhysicalGeneration::Text { generation },
        IndexOperationId::new_v4(),
    )
    .unwrap()
    .transition(IndexStateTransition::Activate)
    .unwrap();
    transaction
        .put(
            ManagedIndexKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: ScopedKey::index_record(active.identity().clone()),
            }
            .to_bytes(),
            encode_index_record(&active),
        )
        .unwrap();
    let partition = TextPartition::Unpartitioned;
    let root = TextManifestRootKey {
        index_id,
        generation,
        partition: partition.fingerprint(),
    };
    transaction
        .put(
            ManagedIndexKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: ScopedKey::TextManifestRoot(root),
            }
            .to_bytes(),
            encode_manifest_root(
                &TextManifestRootValue::try_new(
                    index_id,
                    generation,
                    partition.clone(),
                    TextManifestRevision::new(3).unwrap(),
                    2,
                    2,
                )
                .unwrap(),
            ),
        )
        .unwrap();
    for (page, split) in splits.iter().cloned().enumerate() {
        let page = u32::try_from(page).unwrap();
        transaction
            .put(
                ManagedIndexKey::Data {
                    scope: DataScope::LegacyUnscoped,
                    kind: ScopedKey::TextManifestPage(TextManifestPageKey { root, page }),
                }
                .to_bytes(),
                encode_manifest_page(
                    &TextManifestPageValue::try_new(
                        index_id,
                        generation,
                        partition.clone(),
                        page,
                        vec![split],
                    )
                    .unwrap(),
                ),
            )
            .unwrap();
    }
    let mut statistics =
        crate::index_lifecycle::text::statistics::PreparedTextStatisticsBatch::default();
    for (entity_id, text) in documents {
        let entity = IndexEntity {
            kind: crate::index_lifecycle::IndexElementKind::Node,
            id: IndexEntityId::new(entity_id),
        };
        let contribution = crate::index_lifecycle::text::statistics::present_contribution(
            runtime.analyzer(),
            partition.clone(),
            text,
        )
        .unwrap();
        let transition = crate::index_lifecycle::text::statistics::prepare_source_scan_in_batch(
            &transaction,
            &statistics,
            DataScope::LegacyUnscoped,
            index_id,
            generation,
            entity,
            contribution,
        )
        .await
        .unwrap()
        .unwrap();
        statistics.push(transition).unwrap();
        transaction
            .put(
                ManagedIndexKey::Data {
                    scope: DataScope::LegacyUnscoped,
                    kind: ScopedKey::TextEntityState(TextEntityStateKey { root, entity }),
                }
                .to_bytes(),
                encode_text_entity_state(&TextEntityStateValue {
                    index_id,
                    generation,
                    partition: partition.clone(),
                    entity_kind: entity.kind,
                    entity_id: entity.id,
                    logical_version: TextLogicalVersion::initial(),
                    live: true,
                }),
            )
            .unwrap();
    }
    statistics.validate(&transaction).await.unwrap();
    statistics.stage_validated(&transaction).unwrap();
    transaction.commit().await.unwrap();
    database
        .refresh_runtime_catalog(DataScope::LegacyUnscoped)
        .await
        .unwrap();

    let context = ExecutionContext::new(&database, ParamBindings::default());
    let authority = context
        .managed_text_generation(&runtime, None)
        .await
        .unwrap();
    let TextSearchAuthority::Managed(generation_handle) = authority else {
        panic!("unpartitioned Active text generation must resolve");
    };
    let manifest = context
        .load_text_manifest_root(TextSearchAuthority::Managed(&generation_handle))
        .await
        .unwrap()
        .unwrap();
    let storage_hits = context
        .search_text_manifest_with_scope(
            &manifest,
            "storage",
            1,
            search::text::TextSearchScope::Unrestricted,
        )
        .await
        .unwrap();
    assert_eq!(
        storage_hits
            .iter()
            .map(|hit| hit.entity_id)
            .collect::<Vec<_>>(),
        [9]
    );
    assert!(storage_hits.iter().all(|hit| hit.score.is_finite()));

    let planner_hits = context
        .search_text_manifest_with_scope(
            &manifest,
            "planner",
            1,
            search::text::TextSearchScope::Unrestricted,
        )
        .await
        .unwrap();
    assert_eq!(
        planner_hits
            .iter()
            .map(|hit| hit.entity_id)
            .collect::<Vec<_>>(),
        [7]
    );
    assert!(planner_hits.iter().all(|hit| hit.score.is_finite()));

    database.inner_db().flush().await.unwrap();
    let reader = HelixDB::open_reader_with_object_store_and_config(
        database_name,
        object_store,
        crate::DbConfig::new(),
    )
    .await
    .unwrap();
    let reader_context = ExecutionContext::new(&reader, ParamBindings::default());
    let reader_generation = reader_context
        .managed_text_generation(&runtime, None)
        .await
        .unwrap();
    let TextSearchAuthority::Managed(reader_generation) = reader_generation else {
        panic!("reader resolves the unpartitioned Active text generation");
    };
    let reader_manifest = reader_context
        .load_text_manifest_root(TextSearchAuthority::Managed(&reader_generation))
        .await
        .unwrap()
        .unwrap();
    let reader_hits = reader_context
        .search_text_manifest_with_scope(
            &reader_manifest,
            "planner",
            1,
            search::text::TextSearchScope::Unrestricted,
        )
        .await
        .unwrap();
    assert_eq!(
        reader_hits
            .iter()
            .map(|hit| hit.entity_id)
            .collect::<Vec<_>>(),
        [7]
    );
    assert!(reader_hits.iter().all(|hit| hit.score.is_finite()));

    database
        .inner_db()
        .put(
            ManagedIndexKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: ScopedKey::TextEntityState(TextEntityStateKey {
                    root,
                    entity: IndexEntity {
                        kind: crate::index_lifecycle::IndexElementKind::Node,
                        id: IndexEntityId::new(9),
                    },
                }),
            }
            .to_bytes(),
            encode_text_entity_state(&TextEntityStateValue {
                index_id,
                generation,
                partition: partition.clone(),
                entity_kind: crate::index_lifecycle::IndexElementKind::Node,
                entity_id: IndexEntityId::new(9),
                logical_version: TextLogicalVersion::initial(),
                live: false,
            }),
        )
        .await
        .unwrap();

    let mut filtered = ExecutionContext::new(&database, ParamBindings::default());
    filtered.enable_request_write_scope().await.unwrap();
    let filtered_generation = filtered
        .managed_text_generation(&runtime, None)
        .await
        .unwrap();
    let TextSearchAuthority::Managed(filtered_generation) = filtered_generation else {
        panic!("unpartitioned Active text generation must remain available");
    };
    let filtered_manifest = filtered
        .load_text_manifest_root(TextSearchAuthority::Managed(&filtered_generation))
        .await
        .unwrap()
        .unwrap();
    assert!(filtered
        .search_text_manifest_with_scope(
            &filtered_manifest,
            "storage",
            1,
            search::text::TextSearchScope::Unrestricted,
        )
        .await
        .unwrap()
        .is_empty());

    let corrupt_manifest = database
        .inner_db()
        .begin(slatedb::IsolationLevel::SerializableSnapshot)
        .unwrap();
    corrupt_manifest
        .put(
            ManagedIndexKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: ScopedKey::TextManifestRoot(root),
            }
            .to_bytes(),
            encode_manifest_root(
                &TextManifestRootValue::try_new(
                    index_id,
                    generation,
                    partition.clone(),
                    TextManifestRevision::new(3).unwrap(),
                    1,
                    1,
                )
                .unwrap(),
            ),
        )
        .unwrap();
    corrupt_manifest
        .put(
            ManagedIndexKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: ScopedKey::TextManifestPage(TextManifestPageKey { root, page: 0 }),
            }
            .to_bytes(),
            encode_manifest_page(
                &TextManifestPageValue::try_new(index_id, generation, partition, 0, splits)
                    .unwrap(),
            ),
        )
        .unwrap();
    corrupt_manifest.commit().await.unwrap();

    let corrupt_context = ExecutionContext::new(&database, ParamBindings::default());
    let corrupt_authority = corrupt_context
        .managed_text_generation(&runtime, None)
        .await
        .unwrap();
    let corrupt_root = corrupt_context
        .load_text_manifest_root(corrupt_authority.as_ref())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        corrupt_context
            .search_text_manifest_with_scope(
                &corrupt_root,
                "storage",
                1,
                search::text::TextSearchScope::Unrestricted,
            )
            .await,
        Err(HelixDbError::IndexCatalogCorruption(message))
            if message.contains("pages exceed their root split count")
    ));
    filtered.abort_request_write_scope();
}

#[tokio::test]
async fn managed_vector_search_rejects_missing_physical_metadata() {
    let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
    let writer = HelixDB::open_with_object_store_for_tests(
        "search-storage-missing-vector-metadata",
        object_store,
    )
    .await
    .unwrap();
    let physical_name = "missing-vector-physical";
    let identity = VectorGenerationIdentity::try_new(
        DataScope::LegacyUnscoped,
        0x32,
        physical_name.to_string(),
        crate::search::vector::index_id_from_name(physical_name),
        NonZeroU64::MIN,
        1,
        crate::index_lifecycle::IndexElementKind::Node,
        VectorDimension::try_new(2).unwrap(),
    )
    .unwrap();
    let generation = ValidatedVectorGenerationHandle::create_current::<
        crate::search::vector::distance::Cosine,
    >(identity)
    .unwrap();
    let context = ExecutionContext::new(&writer, ParamBindings::default());
    let resolved = resolved_vector_generation(generation);

    assert!(matches!(
        context
            .search_vector_index::<crate::search::vector::distance::Cosine>(
                &[1.0, 0.0],
                1,
                VectorSearchAuthority::Managed(&resolved),
            )
            .await,
        Err(HelixDbError::InvariantViolation(message))
            if message.contains("missing physical metadata")
    ));
}

#[tokio::test]
async fn managed_vector_search_rejects_generation_distance_mismatch_before_storage() {
    let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
    let writer = HelixDB::open_with_object_store_for_tests(
        "search-storage-managed-distance-mismatch",
        object_store,
    )
    .await
    .unwrap();
    let physical_name = "managed-euclidean-physical";
    let identity = VectorGenerationIdentity::try_new(
        DataScope::LegacyUnscoped,
        0x35,
        physical_name.to_string(),
        crate::search::vector::index_id_from_name(physical_name),
        NonZeroU64::MIN,
        1,
        crate::index_lifecycle::IndexElementKind::Node,
        VectorDimension::try_new(2).unwrap(),
    )
    .unwrap();
    let generation = ValidatedVectorGenerationHandle::create_current::<
        crate::search::vector::distance::Euclidean,
    >(identity)
    .unwrap();
    let context = ExecutionContext::new(&writer, ParamBindings::default());
    let resolved = resolved_vector_generation(generation);

    assert!(matches!(
        context
            .search_vector_index::<crate::search::vector::distance::Cosine>(
                &[1.0, 0.0],
                1,
                VectorSearchAuthority::Managed(&resolved),
            )
            .await,
        Err(HelixDbError::InvariantViolation(message))
            if message.contains("validated vector read factory rejected generation")
    ));
}

#[tokio::test]
async fn managed_vector_search_rejects_descriptor_metadata_dimension_mismatch() {
    let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
    let writer =
        HelixDB::open_with_object_store_for_tests("search-storage-managed-dimension", object_store)
            .await
            .unwrap();
    let index = VectorIndex::<crate::search::vector::distance::Cosine>::new("managed-vector");
    let txn = writer
        .inner_db()
        .begin(slatedb::IsolationLevel::Snapshot)
        .unwrap();
    index
        .create(
            &txn,
            crate::search::vector::VectorIndexConfig::new("managed-vector", "embedding", 2),
        )
        .await
        .unwrap();
    txn.commit().await.unwrap();
    let identity = VectorGenerationIdentity::try_new(
        DataScope::LegacyUnscoped,
        0x33,
        "managed-vector".to_string(),
        crate::search::vector::index_id_from_name("managed-vector"),
        NonZeroU64::MIN,
        1,
        crate::index_lifecycle::IndexElementKind::Node,
        VectorDimension::try_new(3).unwrap(),
    )
    .unwrap();
    let generation = ValidatedVectorGenerationHandle::create_current::<
        crate::search::vector::distance::Cosine,
    >(identity)
    .unwrap();
    let context = ExecutionContext::new(&writer, ParamBindings::default());
    let resolved = resolved_vector_generation(generation);
    assert!(matches!(
        context
            .search_vector_index::<crate::search::vector::distance::Cosine>(
                &[1.0, 0.0],
                1,
                VectorSearchAuthority::Managed(&resolved),
            )
            .await,
        Err(HelixDbError::InvariantViolation(message))
            if message.contains("metadata contract mismatch")
    ));
}

#[tokio::test]
async fn managed_vector_search_covers_direct_writer_and_reader_views() {
    let token = crate::ProcessLocalDatabaseToken::new("search-storage-direct-vector-views")
        .expect("process-local token validates");
    let writer = HelixDB::open_with_process_local_token_for_tests(token.clone())
        .await
        .unwrap();
    let physical_name = "direct-vector-physical";
    let index = VectorIndex::<crate::search::vector::distance::Cosine>::new(physical_name)
        .with_scripted_layers(vec![1])
        .unwrap();
    let transaction = writer
        .inner_db()
        .begin(slatedb::IsolationLevel::Snapshot)
        .unwrap();
    index
        .create(
            &transaction,
            crate::search::vector::VectorIndexConfig::new(physical_name, "embedding", 2),
        )
        .await
        .unwrap();
    index.insert(&transaction, 7, &[1.0, 0.0]).await.unwrap();
    transaction.commit().await.unwrap();

    let identity = VectorGenerationIdentity::try_new(
        DataScope::LegacyUnscoped,
        0x34,
        physical_name.to_string(),
        crate::search::vector::index_id_from_name(physical_name),
        NonZeroU64::MIN,
        1,
        crate::index_lifecycle::IndexElementKind::Node,
        VectorDimension::try_new(2).unwrap(),
    )
    .unwrap();
    let generation = ValidatedVectorGenerationHandle::create_current::<
        crate::search::vector::distance::Cosine,
    >(identity)
    .unwrap();

    let writer_context = ExecutionContext::new(&writer, ParamBindings::default());
    let writer_generation = resolved_vector_generation(generation.clone());
    let writer_results = writer_context
        .search_vector_index::<crate::search::vector::distance::Cosine>(
            &[1.0, 0.0],
            1,
            VectorSearchAuthority::Managed(&writer_generation),
        )
        .await
        .unwrap();
    assert_eq!(writer_results[0].entity_id(), 7);

    writer.inner_db().flush().await.unwrap();
    let reader = HelixDB::open_reader(crate::HelixDbSource::InMemoryToken { token })
        .await
        .unwrap();
    let reader_context = ExecutionContext::new(&reader, ParamBindings::default());
    let reader_generation = resolved_vector_generation(generation);
    let reader_results = reader_context
        .search_vector_index::<crate::search::vector::distance::Cosine>(
            &[1.0, 0.0],
            1,
            VectorSearchAuthority::Managed(&reader_generation),
        )
        .await
        .unwrap();
    assert_eq!(reader_results[0].entity_id(), 7);
}

#[tokio::test]
async fn managed_read_plan_uses_only_exact_sequence_descriptor_cache() {
    let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
    let writer = HelixDB::open_with_object_store_for_tests(
        "search-storage-managed-cache-factory",
        object_store,
    )
    .await
    .unwrap();
    let physical_name = "managed-cache-physical";
    let index = VectorIndex::<crate::search::vector::distance::Cosine>::new(physical_name)
        .with_scripted_layers(vec![1])
        .unwrap();
    let txn = writer
        .inner_db()
        .begin(slatedb::IsolationLevel::Snapshot)
        .unwrap();
    index
        .create(
            &txn,
            crate::search::vector::VectorIndexConfig::new(physical_name, "embedding", 2),
        )
        .await
        .unwrap();
    index.insert(&txn, 7, &[1.0, 0.0]).await.unwrap();
    txn.commit().await.unwrap();

    let identity = VectorGenerationIdentity::try_new(
        DataScope::LegacyUnscoped,
        0x44,
        physical_name.to_string(),
        crate::search::vector::index_id_from_name(physical_name),
        NonZeroU64::MIN,
        1,
        crate::index_lifecycle::IndexElementKind::Node,
        VectorDimension::try_new(2).unwrap(),
    )
    .unwrap();
    let generation = ValidatedVectorGenerationHandle::create_current::<
        crate::search::vector::distance::Cosine,
    >(identity)
    .unwrap();
    let snapshot = writer.inner_db().snapshot().unwrap();
    let store = Arc::new(crate::search::vector::VectorMemoryStore::new(
        DataScope::LegacyUnscoped,
        generation.physical_index_id(),
        snapshot.seq(),
    ));
    store.insert_upper_vector(7, Bytes::from_static(b"invalid cached vector row"));
    let (entry, owns_hydration) = writer.vector_cache_registry().entry_for(&generation);
    assert!(owns_hydration);
    assert!(entry.finish_hydration(store));
    drop(snapshot);

    let mut context = ExecutionContext::new(&writer, ParamBindings::default());
    context.enable_request_read_view().await.unwrap();
    let resolved = resolved_vector_generation(generation);
    assert!(matches!(
        context
            .search_vector_index::<crate::search::vector::distance::Cosine>(
                &[1.0, 0.0],
                1,
                VectorSearchAuthority::Managed(&resolved),
            )
            .await,
        Err(HelixDbError::InvalidVectorItem(_))
    ));
}

#[tokio::test]
async fn write_request_vector_search_uses_eager_transaction_and_aborts_its_rows() {
    let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
    let database = HelixDB::open_with_object_store_for_tests(
        "search-storage-write-request-transaction",
        object_store,
    )
    .await
    .unwrap();
    let index = VectorIndex::<crate::search::vector::distance::Cosine>::new("request-vector");
    let create = database
        .inner_db()
        .begin(slatedb::IsolationLevel::Snapshot)
        .unwrap();
    index
        .create(
            &create,
            crate::search::vector::VectorIndexConfig::new("request-vector", "embedding", 2),
        )
        .await
        .unwrap();
    create.commit().await.unwrap();

    let mut context = ExecutionContext::new(&database, ParamBindings::default());
    context.enable_request_write_scope().await.unwrap();
    let active = context
        .active_write_tx()
        .expect("write scope starts its transaction eagerly");
    index.insert(&active.txn, 7, &[1.0, 0.0]).await.unwrap();

    let identity = VectorGenerationIdentity::try_new(
        DataScope::LegacyUnscoped,
        0x55,
        "request-vector".to_string(),
        crate::search::vector::index_id_from_name("request-vector"),
        NonZeroU64::MIN,
        1,
        crate::index_lifecycle::IndexElementKind::Node,
        VectorDimension::try_new(2).unwrap(),
    )
    .unwrap();
    let generation = ValidatedVectorGenerationHandle::create_current::<
        crate::search::vector::distance::Cosine,
    >(identity)
    .unwrap();
    let resolved = resolved_vector_generation(generation);

    let results = context
        .search_vector_index::<crate::search::vector::distance::Cosine>(
            &[1.0, 0.0],
            1,
            VectorSearchAuthority::Managed(&resolved),
        )
        .await
        .unwrap();
    assert_eq!(
        results
            .iter()
            .map(|result| result.entity_id())
            .collect::<Vec<_>>(),
        vec![7]
    );

    context.abort_request_write_scope();
    let read = database.inner_db().snapshot().unwrap();
    assert!(index.get_item(read.as_ref(), 7).await.unwrap().is_none());
}
