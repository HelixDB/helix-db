//! Fail-closed physical generation authority during the V2 lifecycle cutover.
//!
//! Text and vector search may only open physical rows after the durable V2
//! repository has resolved an active generation. Keeping this boundary typed
//! prevents configured catalog entries from accidentally acting as physical
//! ownership while the replacement repository is being installed.

use super::*;
use crate::config::{TextIndexDefinition, VectorIndexDefinition};
use crate::encoding::v2::values::property::encode_index_partition_value;
use crate::error::{IndexFamily, IndexLifecycleUnavailableReason};
use crate::index_lifecycle::work::{TextPartition, VectorTenantPartition};
use crate::index_lifecycle::{
    ActiveIndexHandle, ValidatedTextIndexDefinition, ValidatedVectorIndexDefinition,
    VectorPhysicalLayout,
};
use crate::search::vector::{Distance, ValidatedVectorGenerationHandle};
#[cfg(test)]
use crate::HelixStorage;

/// Exhaustive V2 authority for one requested vector partition.
///
/// Unlike the temporary text authority, this type has no legacy/display-name
/// variant, so production vector search cannot represent a descriptorless read.
pub(super) enum VectorSearchAuthority<T> {
    /// The active partitioned generation has no mapping for this tenant.
    AbsentManagedPartition,
    /// The V2 repository validated the exact physical generation.
    Managed(T),
}

/// Normalized vector partition selection before canonical Active resolution.
enum RequestedVectorPartition {
    /// The definition owns one physical namespace directly.
    Unpartitioned,
    /// The request selected one canonical tenant mapping.
    Tenant(VectorTenantPartition),
    /// A nullable tenant expression selected no physical partition.
    Absent,
}

/// Physical vector namespace resolved from canonical state in the request view.
pub(super) struct ResolvedVectorGenerationHandle {
    physical: ValidatedVectorGenerationHandle,
}

impl ResolvedVectorGenerationHandle {
    /// Borrows the descriptor-bound physical vector generation.
    pub(super) const fn physical(&self) -> &ValidatedVectorGenerationHandle {
        &self.physical
    }

    #[cfg(test)]
    fn physical_index_id(&self) -> u64 {
        self.physical.physical_index_id()
    }

    /// Pairs a lower-level storage fixture with its validated generation.
    #[cfg(test)]
    pub(super) const fn for_storage_test(physical: ValidatedVectorGenerationHandle) -> Self {
        Self { physical }
    }
}

impl<T> VectorSearchAuthority<T> {
    /// Borrows a validated handle while preserving its authority state.
    pub(super) const fn as_ref(&self) -> VectorSearchAuthority<&T> {
        match self {
            Self::AbsentManagedPartition => VectorSearchAuthority::AbsentManagedPartition,
            Self::Managed(handle) => VectorSearchAuthority::Managed(handle),
        }
    }
}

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
    /// Resolves one vector generation from active canonical state.
    ///
    /// The active record and optional tenant mapping are read through the same
    /// request view used by the physical search. Missing partition mappings are
    /// empty results; reads never allocate a mapping.
    pub(super) async fn managed_vector_generation<D: Distance>(
        &self,
        definition: &VectorIndexDefinition,
        tenant_value: Option<&DbPropertyValue>,
    ) -> Result<VectorSearchAuthority<ResolvedVectorGenerationHandle>> {
        let requested = ValidatedVectorIndexDefinition::try_from_runtime(definition)?;
        let partition = match (requested.tenant_property(), tenant_value) {
            (None, None) => RequestedVectorPartition::Unpartitioned,
            (Some(_), Some(value)) => match crate::search::text::normalize_tenant_value(value) {
                Some(value) => RequestedVectorPartition::Tenant(
                    VectorTenantPartition::try_new(encode_index_partition_value(value))
                        .map_err(|error| HelixDbError::IndexCatalogCorruption(error.to_string()))?,
                ),
                None => RequestedVectorPartition::Absent,
            },
            (None, Some(_)) | (Some(_), None) => {
                return Err(HelixDbError::IndexCatalogCorruption(
                    "vector request tenant shape disagrees with its canonical definition"
                        .to_string(),
                ));
            }
        };

        if let Some(active_write) = self.active_write_tx() {
            return resolve_vector_generation_in_view::<D>(
                self,
                &active_write.txn,
                self.tenant_scope,
                &requested,
                partition,
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            return resolve_vector_generation_in_view::<D>(
                self,
                view,
                self.tenant_scope,
                &requested,
                partition,
            )
            .await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        resolve_vector_generation_in_view::<D>(
                            self,
                            reader.as_ref(),
                            self.tenant_scope,
                            &requested,
                            partition,
                        )
                        .await
                    }
                    HelixStorage::Writer(writer) => {
                        resolve_vector_generation_in_view::<D>(
                            self,
                            writer.db(),
                            self.tenant_scope,
                            &requested,
                            partition,
                        )
                        .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "vector generation resolution escaped its request read view".to_string(),
            )),
        )
    }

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

/// Revalidates one active record and resolves its exact physical namespace.
async fn resolve_vector_generation_in_view<D: Distance>(
    _context: &ExecutionContext<'_>,
    reader: &(impl slatedb::DbReadOps + Sync),
    scope: crate::encoding::v2::keys::scope::DataScope,
    requested: &ValidatedVectorIndexDefinition,
    partition: RequestedVectorPartition,
) -> Result<VectorSearchAuthority<ResolvedVectorGenerationHandle>> {
    let Some(active) = crate::index_lifecycle::repository::load_active_handle(
        reader,
        scope,
        &requested.identity(),
    )
    .await?
    else {
        return Err(HelixDbError::IndexLifecycleUnavailable {
            family: IndexFamily::Vector,
            reason: IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
        });
    };
    let ActiveIndexHandle::Vector {
        scope,
        index_id,
        generation,
        definition,
        layout,
        ..
    } = &active
    else {
        return Err(HelixDbError::IndexCatalogCorruption(
            "vector generation resolver received another active index family".to_string(),
        ));
    };
    if definition.as_ref() != requested {
        return Err(HelixDbError::IndexCatalogCorruption(
            "runtime vector definition disagrees with its active canonical record".to_string(),
        ));
    }
    let physical_index_id = match (layout, &partition) {
        (
            VectorPhysicalLayout::Unpartitioned { physical_index_id },
            RequestedVectorPartition::Unpartitioned,
        ) => Ok(Some(*physical_index_id)),
        (VectorPhysicalLayout::Partitioned, RequestedVectorPartition::Tenant(partition)) => {
            crate::index_lifecycle::repository::load_vector_partition_mapping(
                reader,
                *scope,
                *index_id,
                *generation,
                *layout,
                partition,
            )
            .await
        }
        (VectorPhysicalLayout::Partitioned, RequestedVectorPartition::Absent) => Ok(None),
        (
            VectorPhysicalLayout::Unpartitioned { .. },
            RequestedVectorPartition::Tenant(_) | RequestedVectorPartition::Absent,
        )
        | (VectorPhysicalLayout::Partitioned, RequestedVectorPartition::Unpartitioned) => {
            Err(HelixDbError::IndexCatalogCorruption(
                "vector partition authority disagrees with its active physical layout".to_string(),
            ))
        }
    }?;
    let Some(physical_index_id) = physical_index_id else {
        return Ok(VectorSearchAuthority::AbsentManagedPartition);
    };
    let physical =
        ValidatedVectorGenerationHandle::try_from_active::<D>(&active, physical_index_id)
            .map_err(|error| HelixDbError::IndexCatalogCorruption(error.to_string()))?;
    Ok(VectorSearchAuthority::Managed(
        ResolvedVectorGenerationHandle { physical },
    ))
}

#[cfg(test)]
mod tests;
