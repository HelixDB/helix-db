//! Fail-closed physical text generation authority during the V2 lifecycle
//! cutover.
//!
//! Text search may only open physical rows after the durable V2 repository
//! has resolved an active generation; vector search resolves its own in
//! [`super::vector`]. Keeping this boundary typed
//! prevents configured catalog entries from accidentally acting as physical
//! ownership while the replacement repository is being installed.

use super::*;
use crate::config::TextIndexDefinition;
use crate::encoding::v2::values::property::encode_index_partition_value;
use crate::error::{IndexFamily, IndexLifecycleUnavailableReason};
use crate::index_lifecycle::work::TextPartition;
use crate::index_lifecycle::{ActiveIndexHandle, ValidatedTextIndexDefinition};
#[cfg(test)]
use crate::HelixStorage;

/// Exhaustive V2 authority for one requested text partition.
///
/// There is deliberately no display-name or legacy variant: only an Active
/// canonical record may authorize V2 manifest, state, cache, or blob access.
pub(super) enum TextSearchAuthority<T> {
    /// The Active partitioned definition has no normalized tenant here.
    AbsentManagedPartition,
    /// The V2 repository validated the exact physical generation.
    Managed(T),
}

/// Normalized text partition selection before canonical Active resolution.
enum RequestedTextPartition {
    /// The request selected one canonical physical partition.
    Present(TextPartition),
    /// A nullable tenant expression selected no physical partition.
    Absent,
}

impl<T> TextSearchAuthority<T> {
    /// Borrows a validated handle while preserving its authority state.
    pub(super) const fn as_ref(&self) -> TextSearchAuthority<&T> {
        match self {
            Self::AbsentManagedPartition => TextSearchAuthority::AbsentManagedPartition,
            Self::Managed(handle) => TextSearchAuthority::Managed(handle),
        }
    }
}

/// Active text generation and partition resolved in the stable request view.
pub(super) struct ResolvedTextGenerationHandle {
    physical: crate::index_lifecycle::text::serving::ActiveTextServingAuthority,
    partition: TextPartition,
}

impl ResolvedTextGenerationHandle {
    /// Borrows the family-refined authority used for root ownership checks.
    pub(super) const fn physical(
        &self,
    ) -> &crate::index_lifecycle::text::serving::ActiveTextServingAuthority {
        &self.physical
    }

    /// Borrows the normalized text partition selected by the request.
    pub(super) const fn partition(&self) -> &TextPartition {
        &self.partition
    }
}

impl<'db> ExecutionContext<'db> {
    /// Resolves one text generation from active canonical state.
    ///
    /// Tenant normalization selects a partition without creating any durable
    /// row. A missing normalized tenant is an empty managed partition; every
    /// present partition remains generation-owned.
    pub(super) async fn managed_text_generation(
        &self,
        definition: &TextIndexDefinition,
        tenant_value: Option<&DbPropertyValue>,
    ) -> Result<TextSearchAuthority<ResolvedTextGenerationHandle>> {
        let requested = ValidatedTextIndexDefinition::try_from_runtime(definition)?;
        let partition = match (requested.tenant_property(), tenant_value) {
            (None, None) => RequestedTextPartition::Present(TextPartition::Unpartitioned),
            (Some(_), Some(value)) => match crate::search::text::normalize_tenant_value(value) {
                Some(value) => RequestedTextPartition::Present(
                    TextPartition::try_tenant_value(encode_index_partition_value(value))
                        .map_err(|error| HelixDbError::IndexCatalogCorruption(error.to_string()))?,
                ),
                None => RequestedTextPartition::Absent,
            },
            (None, Some(_)) | (Some(_), None) => {
                return Err(HelixDbError::IndexCatalogCorruption(
                    "text request tenant shape disagrees with its canonical definition".to_string(),
                ));
            }
        };

        self.resolve_text_generation(&requested, partition).await
    }

    /// Resolves a normalized text partition through the request's stable view.
    async fn resolve_text_generation(
        &self,
        requested: &ValidatedTextIndexDefinition,
        partition: RequestedTextPartition,
    ) -> Result<TextSearchAuthority<ResolvedTextGenerationHandle>> {
        if let Some(active_write) = self.active_write_tx() {
            return resolve_text_generation_in_view(
                self,
                &active_write.txn,
                self.tenant_scope,
                requested,
                partition,
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            return resolve_text_generation_in_view(
                self,
                view,
                self.tenant_scope,
                requested,
                partition,
            )
            .await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        resolve_text_generation_in_view(
                            self,
                            reader.as_ref(),
                            self.tenant_scope,
                            requested,
                            partition,
                        )
                        .await
                    }
                    HelixStorage::Writer(writer) => {
                        resolve_text_generation_in_view(
                            self,
                            writer.db(),
                            self.tenant_scope,
                            requested,
                            partition,
                        )
                        .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "text generation resolution escaped its request read view".to_string(),
            )),
        )
    }
}

/// Revalidates one Active text record and binds its exact request partition.
async fn resolve_text_generation_in_view(
    _context: &ExecutionContext<'_>,
    reader: &(impl slatedb::DbReadOps + Sync),
    scope: crate::encoding::v2::keys::scope::DataScope,
    requested: &ValidatedTextIndexDefinition,
    partition: RequestedTextPartition,
) -> Result<TextSearchAuthority<ResolvedTextGenerationHandle>> {
    let Some(active) = crate::index_lifecycle::repository::load_active_handle(
        reader,
        scope,
        &requested.identity(),
    )
    .await?
    else {
        return Err(HelixDbError::IndexLifecycleUnavailable {
            family: IndexFamily::Text,
            reason: IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
        });
    };
    let ActiveIndexHandle::Text { definition, .. } = &active else {
        return Err(HelixDbError::IndexCatalogCorruption(
            "text generation resolver received another active index family".to_string(),
        ));
    };
    if definition.as_ref() != requested {
        return Err(HelixDbError::IndexCatalogCorruption(
            "runtime text definition disagrees with its active canonical record".to_string(),
        ));
    }
    let RequestedTextPartition::Present(partition) = partition else {
        return Ok(TextSearchAuthority::AbsentManagedPartition);
    };
    let physical =
        crate::index_lifecycle::text::serving::ActiveTextServingAuthority::try_from_active(
            &active,
        )?;
    Ok(TextSearchAuthority::Managed(ResolvedTextGenerationHandle {
        physical,
        partition,
    }))
}

#[cfg(test)]
mod tests {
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
        PhysicalGeneration, ValidatedDynamicIndexDefinition,
    };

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
            TextSearchAuthority::<ResolvedTextGenerationHandle>::AbsentManagedPartition.as_ref(),
            TextSearchAuthority::AbsentManagedPartition
        ));
    }

    #[tokio::test]
    async fn text_resolution_covers_direct_and_transaction_owned_views() {
        let text = TextIndexDefinition::new_node("Document", "body").unwrap();
        let validated_text = ValidatedTextIndexDefinition::try_from_runtime(&text).unwrap();
        let token = crate::ProcessLocalDatabaseToken::new("generation-direct-runtime-views")
            .expect("process-local token validates");
        let writer = HelixDB::open_with_process_local_token_for_tests(token.clone())
            .await
            .unwrap();
        seed_active_text(&writer, &validated_text).await;
        writer
            .refresh_runtime_catalog(DataScope::LegacyUnscoped)
            .await
            .unwrap();

        let direct_writer = ExecutionContext::new(&writer, ParamBindings::default());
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
                .managed_text_generation(&text, None)
                .await
                .unwrap(),
            TextSearchAuthority::Managed(_)
        ));
        transaction.abort_request_write_scope();

        let unexpected_tenant = DbPropertyValue::String("unexpected".to_string());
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
                .managed_text_generation(&text, None)
                .await
                .unwrap(),
            TextSearchAuthority::Managed(_)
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
        let token =
            crate::ProcessLocalDatabaseToken::new("text-generation-null-authority").unwrap();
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
}
