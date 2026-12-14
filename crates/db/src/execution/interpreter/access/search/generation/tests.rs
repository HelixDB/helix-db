use helix_planner::context::ParamBindings;
use slatedb::IsolationLevel;

use super::*;
use crate::config::TextAnalyzerKind;
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::ManagedIndexKey;
use crate::encoding::v2::keys::ScopedKey;
use crate::encoding::v2::values::encode_index_record;
use crate::index_lifecycle::{
    IndexGenerationId, IndexOperationId, IndexRecordV2, IndexRevision, IndexStateTransition,
    PhysicalGeneration, ValidatedDynamicIndexDefinition, VectorGenerationDescriptor,
};
use crate::search::vector::VectorDistanceMetric;

/// Persists one active vector record and its optional tenant mapping.
async fn seed_active_vector(
    db: &HelixDB,
    definition: &ValidatedVectorIndexDefinition,
    tenant: Option<&VectorTenantPartition>,
) -> (IndexRecordV2, crate::index_lifecycle::VectorPhysicalIndexId) {
    let transaction = db
        .inner_db()
        .begin(IsolationLevel::SerializableSnapshot)
        .unwrap();
    let index_id = crate::index_lifecycle::repository::allocate_index_id(&transaction)
        .await
        .unwrap();
    let generation = IndexGenerationId::initial();
    let (layout, physical_index_id) = match tenant {
        None => {
            let physical_index_id =
                crate::index_lifecycle::repository::allocate_vector_physical_id(&transaction)
                    .await
                    .unwrap();
            (
                VectorPhysicalLayout::Unpartitioned { physical_index_id },
                physical_index_id,
            )
        }
        Some(tenant) => {
            let layout = VectorPhysicalLayout::Partitioned;
            let physical_index_id =
                crate::index_lifecycle::repository::stage_vector_partition_mapping(
                    &transaction,
                    DataScope::LegacyUnscoped,
                    index_id,
                    generation,
                    layout,
                    tenant,
                )
                .await
                .unwrap();
            (layout, physical_index_id)
        }
    };
    let record = IndexRecordV2::building(
        index_id,
        ValidatedDynamicIndexDefinition::Vector(definition.clone()),
        IndexRevision::initial(),
        PhysicalGeneration::Vector {
            generation,
            layout,
            descriptor: VectorGenerationDescriptor::for_definition(definition),
        },
        IndexOperationId::new_v4(),
    )
    .unwrap()
    .transition(IndexStateTransition::Activate)
    .unwrap();
    transaction
        .put(
            ManagedIndexKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: ScopedKey::index_record(record.identity().clone()),
            }
            .to_bytes(),
            encode_index_record(&record),
        )
        .unwrap();
    // Publish like a real activation, under the scope's exclusive
    // lifecycle permit, so cached planning catalogs observe it.
    let publication = db
        .inner
        .index_scope_gates
        .lifecycle_permit(DataScope::LegacyUnscoped)
        .await;
    transaction.commit().await.unwrap();
    drop(publication);
    (record, physical_index_id)
}

/// Persists and registers one Active text generation.
async fn seed_active_text(
    db: &HelixDB,
    definition: &ValidatedTextIndexDefinition,
) -> IndexRecordV2 {
    let transaction = db
        .inner_db()
        .begin(IsolationLevel::SerializableSnapshot)
        .unwrap();
    let index_id = crate::index_lifecycle::repository::allocate_index_id(&transaction)
        .await
        .unwrap();
    let generation = IndexGenerationId::initial();
    let record = IndexRecordV2::building(
        index_id,
        ValidatedDynamicIndexDefinition::Text(definition.clone()),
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
                kind: ScopedKey::index_record(record.identity().clone()),
            }
            .to_bytes(),
            encode_index_record(&record),
        )
        .unwrap();
    // Publish like a real activation, under the scope's exclusive
    // lifecycle permit, so cached planning catalogs observe it.
    let publication = db
        .inner
        .index_scope_gates
        .lifecycle_permit(DataScope::LegacyUnscoped)
        .await;
    transaction.commit().await.unwrap();
    drop(publication);
    record
}

#[test]
fn absent_authority_borrows_without_inventing_a_generation() {
    assert!(matches!(
        VectorSearchAuthority::<ResolvedVectorGenerationHandle>::AbsentManagedPartition.as_ref(),
        VectorSearchAuthority::AbsentManagedPartition
    ));
    assert!(matches!(
        TextSearchAuthority::<ResolvedTextGenerationHandle>::AbsentManagedPartition.as_ref(),
        TextSearchAuthority::AbsentManagedPartition
    ));
}

#[tokio::test]
async fn generation_resolution_covers_direct_and_transaction_owned_views() {
    let vector =
        VectorIndexDefinition::new_node("Document", "embedding", 2, VectorDistanceMetric::Cosine)
            .unwrap();
    let text = TextIndexDefinition::new_node("Document", "body").unwrap();
    let validated_vector = ValidatedVectorIndexDefinition::try_from_runtime(&vector).unwrap();
    let validated_text = ValidatedTextIndexDefinition::try_from_runtime(&text).unwrap();
    let token = crate::ProcessLocalDatabaseToken::new("generation-direct-runtime-views")
        .expect("process-local token validates");
    let writer = HelixDB::open_with_process_local_token_for_tests(token.clone())
        .await
        .unwrap();
    seed_active_vector(&writer, &validated_vector, None).await;
    seed_active_text(&writer, &validated_text).await;
    writer
        .refresh_runtime_catalog(DataScope::LegacyUnscoped)
        .await
        .unwrap();

    let direct_writer = ExecutionContext::new(&writer, ParamBindings::default());
    assert!(matches!(
        direct_writer
            .managed_vector_generation::<crate::search::vector::distance::Cosine>(&vector, None,)
            .await
            .unwrap(),
        VectorSearchAuthority::Managed(_)
    ));
    assert!(matches!(
        direct_writer
            .managed_text_generation(&text, None)
            .await
            .unwrap(),
        TextSearchAuthority::Managed(_)
    ));
    let mut transaction = ExecutionContext::new(&writer, ParamBindings::default());
    transaction.enable_request_write_scope().await.unwrap();
    assert!(matches!(
        transaction
            .managed_vector_generation::<crate::search::vector::distance::Cosine>(&vector, None,)
            .await
            .unwrap(),
        VectorSearchAuthority::Managed(_)
    ));
    assert!(matches!(
        transaction
            .managed_text_generation(&text, None)
            .await
            .unwrap(),
        TextSearchAuthority::Managed(_)
    ));
    transaction.abort_request_write_scope();

    let unexpected_tenant = DbPropertyValue::String("unexpected".to_string());
    assert!(matches!(
        direct_writer
            .managed_vector_generation::<crate::search::vector::distance::Cosine>(
                &vector,
                Some(&unexpected_tenant),
            )
            .await,
        Err(HelixDbError::IndexCatalogCorruption(message))
            if message.contains("tenant shape disagrees")
    ));
    assert!(matches!(
        direct_writer
            .managed_text_generation(&text, Some(&unexpected_tenant))
            .await,
        Err(HelixDbError::IndexCatalogCorruption(message))
            if message.contains("tenant shape disagrees")
    ));

    writer.inner_db().flush().await.unwrap();
    let reader = HelixDB::open_reader(crate::HelixDbSource::InMemoryToken { token })
        .await
        .unwrap();
    let direct_reader = ExecutionContext::new(&reader, ParamBindings::default());
    assert!(matches!(
        direct_reader
            .managed_vector_generation::<crate::search::vector::distance::Cosine>(&vector, None,)
            .await
            .unwrap(),
        VectorSearchAuthority::Managed(_)
    ));
    assert!(matches!(
        direct_reader
            .managed_text_generation(&text, None)
            .await
            .unwrap(),
        TextSearchAuthority::Managed(_)
    ));
}

#[tokio::test]
async fn partitioned_resolution_is_exact_read_only_and_definition_bound() {
    let runtime =
        VectorIndexDefinition::new_node("Document", "embedding", 2, VectorDistanceMetric::Cosine)
            .unwrap()
            .with_tenant_property("tenant_id")
            .unwrap();
    let canonical = ValidatedVectorIndexDefinition::try_from_runtime(&runtime).unwrap();
    let token =
        crate::ProcessLocalDatabaseToken::new("vector-generation-partitioned-resolution").unwrap();
    let db = HelixDB::open_with_process_local_token_for_tests(token)
        .await
        .unwrap();
    let tenant_value = DbPropertyValue::String("acme".to_string());
    let tenant =
        VectorTenantPartition::try_new(encode_index_partition_value(&tenant_value)).unwrap();
    let (_, physical_index_id) = seed_active_vector(&db, &canonical, Some(&tenant)).await;
    db.refresh_runtime_catalog(DataScope::LegacyUnscoped)
        .await
        .unwrap();
    let next_physical_id =
        crate::index_lifecycle::repository::peek_vector_physical_id(db.inner_db().as_ref())
            .await
            .unwrap();

    let mut context = ExecutionContext::new(&db, ParamBindings::default());
    context.enable_request_read_view().await.unwrap();
    let resolved = context
        .managed_vector_generation::<crate::search::vector::distance::Cosine>(
            &runtime,
            Some(&tenant_value),
        )
        .await
        .unwrap();
    let VectorSearchAuthority::Managed(resolved) = resolved else {
        panic!("existing tenant mapping must resolve");
    };
    assert_eq!(resolved.physical_index_id(), physical_index_id.get());

    let absent = context
        .managed_vector_generation::<crate::search::vector::distance::Cosine>(
            &runtime,
            Some(&DbPropertyValue::String("missing".to_string())),
        )
        .await
        .unwrap();
    assert!(matches!(
        absent,
        VectorSearchAuthority::AbsentManagedPartition
    ));
    assert_eq!(
        crate::index_lifecycle::repository::peek_vector_physical_id(db.inner_db().as_ref())
            .await
            .unwrap(),
        next_physical_id
    );

    assert!(matches!(
        context
            .managed_vector_generation::<crate::search::vector::distance::Euclidean>(
                &runtime,
                Some(&tenant_value),
            )
            .await,
        Err(HelixDbError::IndexCatalogCorruption(message))
            if message.contains("semantics")
    ));
    let conflicting = runtime.clone().with_m(8).unwrap();
    assert!(matches!(
        context
            .managed_vector_generation::<crate::search::vector::distance::Cosine>(
                &conflicting,
                Some(&tenant_value),
            )
            .await,
        Err(HelixDbError::IndexCatalogCorruption(message))
            if message.contains("definition disagrees")
    ));
}

#[tokio::test]
async fn generation_resolution_is_request_stable_across_drop_publication() {
    let runtime =
        VectorIndexDefinition::new_node("Document", "embedding", 2, VectorDistanceMetric::Cosine)
            .unwrap();
    let canonical = ValidatedVectorIndexDefinition::try_from_runtime(&runtime).unwrap();
    let token = crate::ProcessLocalDatabaseToken::new("vector-generation-stable-drop").unwrap();
    let db = HelixDB::open_with_process_local_token_for_tests(token)
        .await
        .unwrap();
    let (active, _) = seed_active_vector(&db, &canonical, None).await;
    db.refresh_runtime_catalog(DataScope::LegacyUnscoped)
        .await
        .unwrap();
    let mut stable = ExecutionContext::new(&db, ParamBindings::default());
    stable.enable_request_read_view().await.unwrap();
    assert!(matches!(
        stable
            .managed_vector_generation::<crate::search::vector::distance::Cosine>(&runtime, None,)
            .await
            .unwrap(),
        VectorSearchAuthority::Managed(_)
    ));

    let dropping = active
        .transition(IndexStateTransition::BeginDrop {
            drop_operation_id: IndexOperationId::new_v4(),
        })
        .unwrap();
    db.inner_db()
        .put(
            ManagedIndexKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: ScopedKey::index_record(dropping.identity().clone()),
            }
            .to_bytes(),
            encode_index_record(&dropping),
        )
        .await
        .unwrap();

    assert!(matches!(
        stable
            .managed_vector_generation::<crate::search::vector::distance::Cosine>(&runtime, None,)
            .await
            .unwrap(),
        VectorSearchAuthority::Managed(_)
    ));
    let current = ExecutionContext::new(&db, ParamBindings::default());
    assert!(matches!(
        current
            .managed_vector_generation::<crate::search::vector::distance::Cosine>(&runtime, None,)
            .await,
        Err(HelixDbError::IndexLifecycleUnavailable {
            family: IndexFamily::Vector,
            reason: IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
        })
    ));
}

#[tokio::test]
async fn text_resolution_is_definition_and_partition_bound() {
    let runtime = TextIndexDefinition::new_node("Document", "body")
        .unwrap()
        .with_tenant_property("tenant_id")
        .unwrap();
    let canonical = ValidatedTextIndexDefinition::try_from_runtime(&runtime).unwrap();
    let token = crate::ProcessLocalDatabaseToken::new("text-generation-resolution").unwrap();
    let db = HelixDB::open_with_process_local_token_for_tests(token)
        .await
        .unwrap();
    let active = seed_active_text(&db, &canonical).await;
    db.refresh_runtime_catalog(DataScope::LegacyUnscoped)
        .await
        .unwrap();
    let tenant_value = DbPropertyValue::String("acme".to_string());
    let expected_partition =
        TextPartition::try_tenant_value(encode_index_partition_value(&tenant_value)).unwrap();
    let mut context = ExecutionContext::new(&db, ParamBindings::default());
    context.enable_request_read_view().await.unwrap();

    let resolved = context
        .managed_text_generation(&runtime, Some(&tenant_value))
        .await
        .unwrap();
    let TextSearchAuthority::Managed(resolved) = resolved else {
        panic!("normalized text tenant must resolve");
    };
    assert_eq!(resolved.partition(), &expected_partition);
    assert_eq!(resolved.physical().index_id(), active.index_id());
    assert_eq!(
        resolved.physical().generation(),
        active.state().physical().unwrap().generation()
    );

    assert!(matches!(
        context
            .managed_text_generation(&runtime, Some(&DbPropertyValue::Null))
            .await
            .unwrap(),
        TextSearchAuthority::AbsentManagedPartition
    ));
    let conflicting = runtime
        .clone()
        .with_analyzer(TextAnalyzerKind::WhitespaceLowercase);
    assert!(matches!(
        context
            .managed_text_generation(&conflicting, Some(&tenant_value))
            .await,
        Err(HelixDbError::IndexCatalogCorruption(message))
            if message.contains("definition disagrees")
    ));
}

#[tokio::test]
async fn absent_text_tenant_still_requires_active_canonical_authority() {
    let runtime = TextIndexDefinition::new_node("Document", "body")
        .unwrap()
        .with_tenant_property("tenant_id")
        .unwrap();
    let token = crate::ProcessLocalDatabaseToken::new("text-generation-null-authority").unwrap();
    let db = HelixDB::open_with_process_local_token_for_tests(token)
        .await
        .unwrap();
    let mut context = ExecutionContext::new(&db, ParamBindings::default());
    context.enable_request_read_view().await.unwrap();

    assert!(matches!(
        context
            .managed_text_generation(&runtime, Some(&DbPropertyValue::Null))
            .await,
        Err(HelixDbError::IndexLifecycleUnavailable {
            family: IndexFamily::Text,
            reason: IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
        })
    ));
}

#[tokio::test]
async fn absent_vector_tenant_requires_active_canonical_authority() {
    let runtime =
        VectorIndexDefinition::new_node("Document", "embedding", 2, VectorDistanceMetric::Cosine)
            .unwrap()
            .with_tenant_property("tenant_id")
            .unwrap();
    let canonical = ValidatedVectorIndexDefinition::try_from_runtime(&runtime).unwrap();
    let missing_token =
        crate::ProcessLocalDatabaseToken::new("vector-generation-null-missing").unwrap();
    let missing = HelixDB::open_with_process_local_token_for_tests(missing_token)
        .await
        .unwrap();
    let mut missing_context = ExecutionContext::new(&missing, ParamBindings::default());
    missing_context.enable_request_read_view().await.unwrap();
    assert!(matches!(
        missing_context
            .managed_vector_generation::<crate::search::vector::distance::Cosine>(
                &runtime,
                Some(&DbPropertyValue::Null),
            )
            .await,
        Err(HelixDbError::IndexLifecycleUnavailable {
            family: IndexFamily::Vector,
            reason: IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
        })
    ));

    let token = crate::ProcessLocalDatabaseToken::new("vector-generation-null-active").unwrap();
    let db = HelixDB::open_with_process_local_token_for_tests(token)
        .await
        .unwrap();
    let seeded_tenant = VectorTenantPartition::try_new(encode_index_partition_value(
        &DbPropertyValue::String("seed".to_string()),
    ))
    .unwrap();
    seed_active_vector(&db, &canonical, Some(&seeded_tenant)).await;
    db.refresh_runtime_catalog(DataScope::LegacyUnscoped)
        .await
        .unwrap();
    let mut context = ExecutionContext::new(&db, ParamBindings::default());
    context.enable_request_read_view().await.unwrap();
    assert!(matches!(
        context
            .managed_vector_generation::<crate::search::vector::distance::Cosine>(
                &runtime,
                Some(&DbPropertyValue::Null),
            )
            .await
            .unwrap(),
        VectorSearchAuthority::AbsentManagedPartition
    ));
}
