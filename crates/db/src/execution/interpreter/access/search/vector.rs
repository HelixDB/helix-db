//! The interpreter's one vector query.
//!
//! [`ExecutionContext::vector_query`] answers a checked vector search. It
//! chooses the read the request owns once, loads the Active record once,
//! selects pending queue entries from that record, resolves the physical
//! generation and partition the request names, searches the generation,
//! overlays the pending vectors and types the results. Argument checks stay
//! with the caller ([`super::dispatch`]).

use std::sync::Arc;

use slatedb::DbReadOps;

use super::dispatch::{settle_physical, Settlement};
use super::*;
use crate::config::{VectorElementType, VectorIndexDefinition};
use crate::encoding::v2::values::indexes::vector::VectorEntityKind;
use crate::encoding::v2::values::property::encode_index_partition_value;
use crate::error::{IndexFamily, IndexLifecycleUnavailableReason};
use crate::index_lifecycle::work::{TextPartition, VectorTenantPartition};
use crate::index_lifecycle::{
    ActiveIndexHandle, ValidatedVectorIndexDefinition, VectorPhysicalLayout,
};
use crate::search::vector::distance::{with_distance, Distance};
use crate::search::vector::{
    RestrictedVectorCandidates, SearchResult, TypedVectorSearchResult,
    ValidatedVectorGenerationHandle, ValidatedVectorReadIndex, VectorReadVisibility,
};
#[cfg(test)]
use crate::HelixStorage;

/// One vector search whose arguments the caller has checked.
pub(super) struct VectorQuery<'a> {
    /// The runtime definition of the searched index.
    pub(super) definition: &'a VectorIndexDefinition,
    /// The evaluated tenant value; present exactly when the definition is
    /// partitioned by a tenant property.
    pub(super) tenant_value: Option<&'a DbPropertyValue>,
    /// The query vector.
    pub(super) query: &'a [f32],
    /// How many results to return.
    pub(super) k: usize,
    /// The traversal restriction, when the search ranks only these entities.
    pub(super) candidates: Option<&'a RestrictedVectorCandidates>,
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

/// Where one vector search looks, resolved from the Active record.
#[allow(
    clippy::large_enum_variant,
    reason = "one target lives on the stack for one query; boxing would allocate per query"
)]
enum VectorSearchTarget {
    /// A nullable tenant expression selected no partition, so nothing matches.
    NoPartition,
    /// The selected tenant partition has no physical namespace yet; only its
    /// pending vectors can match.
    PendingOnly(VectorTenantPartition),
    /// The physical generation that holds the partition's published rows.
    Generation {
        physical: ValidatedVectorGenerationHandle,
        partition: TextPartition,
    },
}

impl<'db> ExecutionContext<'db> {
    /// Returns the `k` nearest entities of the request's Active generation in
    /// its tenant partition, only among `candidates` when given, pending
    /// queue entries included, ranked by `(distance, entity id)`.
    ///
    /// The canonical definition is validated before any read. Every read
    /// then goes through the one view the request owns: its write
    /// transaction, which never attaches the shared cache; else its read
    /// view, which attaches only a cached store proven current for the view's
    /// exact sequence; else, in test builds only, the live handle. Outside
    /// every view production fails closed.
    pub(super) async fn vector_query(
        &self,
        request: VectorQuery<'_>,
    ) -> Result<Vec<TypedVectorSearchResult>> {
        let requested = ValidatedVectorIndexDefinition::try_from_runtime(request.definition)?;
        if let Some(active) = self.active_write_tx() {
            let view = crate::transaction::Mutation::mutation_view(&active.txn);
            return self
                .vector_query_in(
                    &view,
                    VectorReadVisibility::Unavailable,
                    &requested,
                    &request,
                )
                .await;
        }
        if let Some(view) = self.request_read_view() {
            return self
                .vector_query_in(
                    view,
                    VectorReadVisibility::Comparable(view.comparable_sequence()),
                    &requested,
                    &request,
                )
                .await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        self.vector_query_in(
                            reader.as_ref(),
                            VectorReadVisibility::Unavailable,
                            &requested,
                            &request,
                        )
                        .await
                    }
                    HelixStorage::Writer(writer) => {
                        self.vector_query_in(
                            writer.db(),
                            VectorReadVisibility::Unavailable,
                            &requested,
                            &request,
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

    /// Runs [`Self::vector_query`] through `read`, the request's view.
    async fn vector_query_in(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        visibility: VectorReadVisibility,
        requested: &ValidatedVectorIndexDefinition,
        request: &VectorQuery<'_>,
    ) -> Result<Vec<TypedVectorSearchResult>> {
        // The pending selection and the searched generation both come from
        // this one load of the Active record, so they agree on it.
        let active = crate::index_lifecycle::repository::load_active_handle(
            read,
            self.tenant_scope,
            &requested.identity(),
        )
        .await?;
        let pending = match &active {
            Some(active) => {
                self.pending_selection_of(
                    active,
                    crate::encoding::v2::values::indexes::operation_queue::QueueFamily::Vector,
                )
                .await?
            }
            None => None,
        };
        let entity_kind = match request.definition.element_type() {
            VectorElementType::Node => VectorEntityKind::Node,
            VectorElementType::Edge => VectorEntityKind::Edge,
        };
        with_distance!(
            request.definition.metric(),
            D => {
                let target = resolve_target::<D>(
                    read,
                    requested,
                    request.tenant_value,
                    active.as_ref(),
                )
                .await?;
                Ok(self
                    .overlaid_results::<D>(read, visibility, &target, request, pending)
                    .await?
                    .into_iter()
                    .map(|result| {
                        TypedVectorSearchResult::from_physical(
                            entity_kind,
                            D::SEMANTICS.score(),
                            result,
                        )
                    })
                    .collect())
            }
        )
    }

    /// Merges physical ANN results with exact scores of selected pending
    /// vectors in the searched partition.
    ///
    /// Physical rows of selected pending entities are superseded. A
    /// traversal-restricted search removes them from its allowed set, so it
    /// runs once at `k` within the restricted result cap, or not at all when
    /// no candidate remains. An unrestricted search suppresses them, so they
    /// still route the ANN traversal, and widens past them with
    /// [`settle_physical`]; a search past its suppression limit fails or
    /// reruns with a smaller selection, as
    /// [`PendingSelection::yield_to_suppression_limit`] decides.
    /// Pending vectors pass the same traversal restriction, tenant partition,
    /// and metric as physical rows, are scored exactly on the blocking pool
    /// ([`score_pending_vectors`]), and both sources merge by
    /// `(distance, entity id)`.
    ///
    /// [`PendingSelection::yield_to_suppression_limit`]: super::pending::PendingSelection::yield_to_suppression_limit
    async fn overlaid_results<D: Distance>(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        visibility: VectorReadVisibility,
        target: &VectorSearchTarget,
        request: &VectorQuery<'_>,
        pending: Option<super::pending::PendingSelection>,
    ) -> Result<Vec<SearchResult>> {
        let VectorQuery {
            definition,
            query,
            k,
            candidates,
            ..
        } = *request;
        let (partition, physical) = match target {
            VectorSearchTarget::NoPartition => return Ok(Vec::new()),
            VectorSearchTarget::PendingOnly(partition) => (partition.as_partition(), None),
            VectorSearchTarget::Generation {
                physical,
                partition,
            } => (partition, Some(physical)),
        };
        let Some(mut pending) = pending else {
            return match physical {
                Some(physical) => {
                    search_physical::<D>(self, read, visibility, physical, query, k, candidates)
                        .await
                }
                None => Ok(Vec::new()),
            };
        };
        let suppression_limit = self.max_suppressed_search_results();
        loop {
            let mut pending_scored = score_pending_vectors::<D>(
                &self.execution_control,
                definition,
                partition,
                query,
                k,
                candidates,
                &pending,
            )
            .await?;
            let physical = physical.map(|physical| {
                (
                    physical,
                    candidates.map(|candidates| candidates.without(&pending.superseded)),
                )
            });
            let mut results = match physical {
                // A partition without a namespace has no physical rows, and
                // no physical row can rank once every candidate is
                // superseded, so neither runs a physical search.
                None | Some((_, Some(RestrictedVectorCandidates::Empty))) => Vec::new(),
                Some((physical, unsuperseded)) => {
                    let physical_candidates = unsuperseded.as_ref();
                    let settlement = settle_physical(
                        k,
                        suppression_limit,
                        &pending.superseded,
                        pending.local(),
                        |result: &SearchResult| result.entity_id(),
                        |farthest| {
                            pending_scored
                                .iter()
                                .filter(|pending| pending.score() < farthest.score())
                                .count()
                        },
                        move |request| {
                            search_physical::<D>(
                                self,
                                read,
                                visibility,
                                physical,
                                query,
                                request,
                                physical_candidates,
                            )
                        },
                    )
                    .await?;
                    match settlement {
                        Settlement::Settled(kept) => kept,
                        Settlement::Exceeded { skipped } => {
                            pending.yield_to_suppression_limit(skipped, suppression_limit)?;
                            continue;
                        }
                    }
                }
            };
            results.append(&mut pending_scored);
            results.sort_by(|left, right| {
                left.score()
                    .cmp(&right.score())
                    .then_with(|| left.entity_id().cmp(&right.entity_id()))
            });
            results.truncate(k);
            return Ok(results);
        }
    }
}

/// Checks the Active record `active` against `requested` and resolves where
/// the request's partition lives, reading a tenant mapping through `read`.
///
/// The tenant value must be present exactly when the definition is
/// partitioned. A missing or non-Active record is canonical state
/// unavailable. Missing partition mappings select pending entries only;
/// reads never allocate a mapping.
async fn resolve_target<D: Distance>(
    read: &(impl DbReadOps + Sync),
    requested: &ValidatedVectorIndexDefinition,
    tenant_value: Option<&DbPropertyValue>,
    active: Option<&ActiveIndexHandle>,
) -> Result<VectorSearchTarget> {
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
                "vector request tenant shape disagrees with its canonical definition".to_string(),
            ));
        }
    };
    let Some(active) = active else {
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
    } = active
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
    let (physical_index_id, partition) = match (layout, partition) {
        (
            VectorPhysicalLayout::Unpartitioned { physical_index_id },
            RequestedVectorPartition::Unpartitioned,
        ) => (*physical_index_id, TextPartition::Unpartitioned),
        (VectorPhysicalLayout::Partitioned, RequestedVectorPartition::Tenant(partition)) => {
            let mapped = crate::index_lifecycle::repository::load_vector_partition_mapping(
                read,
                *scope,
                *index_id,
                *generation,
                *layout,
                &partition,
            )
            .await?;
            let Some(physical_index_id) = mapped else {
                return Ok(VectorSearchTarget::PendingOnly(partition));
            };
            (physical_index_id, partition.as_partition().clone())
        }
        (VectorPhysicalLayout::Partitioned, RequestedVectorPartition::Absent) => {
            return Ok(VectorSearchTarget::NoPartition);
        }
        (
            VectorPhysicalLayout::Unpartitioned { .. },
            RequestedVectorPartition::Tenant(_) | RequestedVectorPartition::Absent,
        )
        | (VectorPhysicalLayout::Partitioned, RequestedVectorPartition::Unpartitioned) => {
            return Err(HelixDbError::IndexCatalogCorruption(
                "vector partition authority disagrees with its active physical layout".to_string(),
            ));
        }
    };
    let physical = ValidatedVectorGenerationHandle::try_from_active::<D>(active, physical_index_id)
        .map_err(|error| HelixDbError::IndexCatalogCorruption(error.to_string()))?;
    Ok(VectorSearchTarget::Generation {
        physical,
        partition,
    })
}

/// Searches the published rows of `generation` through `read`, the
/// request's view, attaching a cached store only as `visibility` allows.
///
/// The metric of `D` is checked against the generation before its metadata
/// row is read; see [`ValidatedVectorReadIndex::search`] for the rest.
async fn search_physical<D: Distance>(
    context: &ExecutionContext<'_>,
    read: &(impl DbReadOps + Send + Sync),
    visibility: VectorReadVisibility,
    generation: &ValidatedVectorGenerationHandle,
    query: &[f32],
    k: usize,
    candidates: Option<&RestrictedVectorCandidates>,
) -> Result<Vec<SearchResult>> {
    ValidatedVectorReadIndex::<D>::managed(
        generation,
        context.db.vector_cache_registry(),
        Arc::clone(context.db.simhasher_registry()),
        visibility,
    )
    .map_err(|error| {
        HelixDbError::InvariantViolation(format!(
            "validated vector read factory rejected generation: {error}"
        ))
    })?
    .with_batch_reads(context.db.batch_reads())
    .search(read, query, k, candidates)
    .await
}

/// Pending vectors one exact scoring step scores between cancellation checks.
const PENDING_SCORE_CHUNK: usize = 4_096;

/// Scores, on the blocking pool, the selected pending vectors in `partition`
/// that pass the traversal restriction, and keeps the `k` best by
/// `(distance, entity id)`, best first.
///
/// No other pending vector can rank among the `k` results, and the `k` best
/// settle a physical result exactly as every pending vector would: settling
/// only asks whether at least `k` results rank ahead of it (see
/// [`settle_physical`]). Selection keeps memory and sorting at `k`; the
/// scoring itself still grows with the pending entities and their dimension,
/// which the strong vector bound and the eventual budget cap. Scoring stops
/// between chunks once the request stops awaiting it.
async fn score_pending_vectors<D: Distance>(
    control: &crate::execution_control::ExecutionControl,
    definition: &VectorIndexDefinition,
    partition: &TextPartition,
    query: &[f32],
    k: usize,
    candidates: Option<&RestrictedVectorCandidates>,
    pending: &super::pending::PendingSelection,
) -> Result<Vec<SearchResult>> {
    let dimension = crate::search::vector::VectorDimension::try_new(definition.dimension())
        .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?;
    let entities = pending.entities().clone();
    let partition = partition.clone();
    let candidates = candidates.cloned();
    let query = query.to_vec();
    crate::execution_control::run_blocking(control, move |probe| {
        let rank = |left: &SearchResult, right: &SearchResult| {
            left.score()
                .cmp(&right.score())
                .then_with(|| left.entity_id().cmp(&right.entity_id()))
        };
        let scored = entities
            .iter()
            .filter_map(|pending| {
                let Some((pending_partition, super::pending::PendingValue::Vector(vector))) =
                    &pending.latest
                else {
                    return None;
                };
                let id = pending.entity.id.get();
                (*pending_partition == partition
                    && candidates
                        .as_ref()
                        .is_none_or(|candidates| candidates.contains(id)))
                .then_some((id, &vector[..]))
            })
            .collect::<Vec<_>>();
        let mut best = scored.chunks(PENDING_SCORE_CHUNK).try_fold(
            Vec::with_capacity(k.saturating_add(PENDING_SCORE_CHUNK).min(scored.len())),
            |mut best, chunk| {
                probe.check()?;
                best.extend(crate::search::vector::score_exact_in_memory::<D>(
                    &query,
                    dimension,
                    chunk.iter().copied(),
                )?);
                if best.len() > k {
                    best.select_nth_unstable_by(k, rank);
                    best.truncate(k);
                }
                Ok::<_, HelixDbError>(best)
            },
        )?;
        best.sort_unstable_by(rank);
        Ok(best)
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use bytes::Bytes;
    use helix_planner::context::ParamBindings;
    use slatedb::object_store::memory::InMemory;
    use slatedb::IsolationLevel;

    use super::*;
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::encoding::v2::keys::{IndexEntity, ManagedIndexKey, ScopedKey};
    use crate::encoding::v2::values::encode_index_record;
    use crate::index_lifecycle::{
        IndexElementKind, IndexEntityId, IndexGenerationId, IndexId, IndexOperationId,
        IndexRecordV2, IndexRevision, IndexStateTransition, PhysicalGeneration,
        ValidatedDynamicIndexDefinition, VectorGenerationDescriptor,
    };
    use crate::search;
    use crate::search::vector::distance::Euclidean;
    use crate::search::vector::{VectorDimension, VectorDistanceMetric, VectorGenerationIdentity};

    /// Loads the Active record through `read` and resolves `requested` from
    /// it, as one vector search does.
    async fn resolve_vector_generation<D: Distance>(
        read: &(impl DbReadOps + Sync),
        requested: &ValidatedVectorIndexDefinition,
        tenant_value: Option<&DbPropertyValue>,
    ) -> Result<VectorSearchTarget> {
        let active = crate::index_lifecycle::repository::load_active_handle(
            read,
            DataScope::LegacyUnscoped,
            &requested.identity(),
        )
        .await?;
        resolve_target::<D>(read, requested, tenant_value, active.as_ref()).await
    }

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

    #[tokio::test]
    async fn vector_resolution_covers_direct_and_transaction_owned_views() {
        let vector = VectorIndexDefinition::new_node(
            "Document",
            "embedding",
            2,
            VectorDistanceMetric::Cosine,
        )
        .unwrap();
        let validated_vector = ValidatedVectorIndexDefinition::try_from_runtime(&vector).unwrap();
        let token = crate::ProcessLocalDatabaseToken::new("vector-resolution-runtime-views")
            .expect("process-local token validates");
        let writer = HelixDB::open_with_process_local_token_for_tests(token.clone())
            .await
            .unwrap();
        seed_active_vector(&writer, &validated_vector, None).await;
        writer
            .refresh_runtime_catalog(DataScope::LegacyUnscoped)
            .await
            .unwrap();

        assert!(matches!(
            resolve_vector_generation::<crate::search::vector::distance::Cosine>(
                writer.inner_db().as_ref(),
                &validated_vector,
                None,
            )
            .await
            .unwrap(),
            VectorSearchTarget::Generation { .. }
        ));
        let mut transaction = ExecutionContext::new(&writer, ParamBindings::default());
        transaction.enable_request_write_scope().await.unwrap();
        assert!(matches!(
            resolve_vector_generation::<crate::search::vector::distance::Cosine>(
                &crate::transaction::Mutation::mutation_view(
                    &transaction.active_write_tx().unwrap().txn
                ),
                &validated_vector,
                None,
            )
            .await
            .unwrap(),
            VectorSearchTarget::Generation { .. }
        ));
        transaction.abort_request_write_scope();

        let unexpected_tenant = DbPropertyValue::String("unexpected".to_string());
        assert!(matches!(
            resolve_vector_generation::<crate::search::vector::distance::Cosine>(
                writer.inner_db().as_ref(),
                &validated_vector,
                Some(&unexpected_tenant),
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("tenant shape disagrees")
        ));

        writer.inner_db().flush().await.unwrap();
        let reader = HelixDB::open_reader(crate::HelixDbSource::InMemoryToken { token })
            .await
            .unwrap();
        let HelixStorage::Reader(reader_storage) = reader.storage() else {
            panic!("a reader opens reader storage");
        };
        assert!(matches!(
            resolve_vector_generation::<crate::search::vector::distance::Cosine>(
                reader_storage.as_ref(),
                &validated_vector,
                None,
            )
            .await
            .unwrap(),
            VectorSearchTarget::Generation { .. }
        ));
    }

    #[tokio::test]
    async fn partitioned_resolution_is_exact_read_only_and_definition_bound() {
        let runtime = VectorIndexDefinition::new_node(
            "Document",
            "embedding",
            2,
            VectorDistanceMetric::Cosine,
        )
        .unwrap()
        .with_tenant_property("tenant_id")
        .unwrap();
        let canonical = ValidatedVectorIndexDefinition::try_from_runtime(&runtime).unwrap();
        let token =
            crate::ProcessLocalDatabaseToken::new("vector-generation-partitioned-resolution")
                .unwrap();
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
        let view = context.request_read_view().unwrap();
        let resolved = resolve_vector_generation::<crate::search::vector::distance::Cosine>(
            view,
            &canonical,
            Some(&tenant_value),
        )
        .await
        .unwrap();
        let VectorSearchTarget::Generation {
            physical: resolved, ..
        } = resolved
        else {
            panic!("existing tenant mapping must resolve");
        };
        assert_eq!(resolved.physical_index_id(), physical_index_id.get());

        let missing = DbPropertyValue::String("missing".to_string());
        let unmapped = resolve_vector_generation::<crate::search::vector::distance::Cosine>(
            view,
            &canonical,
            Some(&missing),
        )
        .await
        .unwrap();
        assert!(matches!(
            unmapped,
            VectorSearchTarget::PendingOnly(partition)
                if partition == VectorTenantPartition::try_new(
                    encode_index_partition_value(&missing)
                )
                .unwrap()
        ));
        assert_eq!(
            crate::index_lifecycle::repository::peek_vector_physical_id(db.inner_db().as_ref())
                .await
                .unwrap(),
            next_physical_id
        );

        assert!(matches!(
            resolve_vector_generation::<crate::search::vector::distance::Euclidean>(
                view,
                &canonical,
                Some(&tenant_value),
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("semantics")
        ));
        let conflicting = runtime.clone().with_m(8).unwrap();
        assert!(matches!(
            resolve_vector_generation::<crate::search::vector::distance::Cosine>(
                view,
                &ValidatedVectorIndexDefinition::try_from_runtime(&conflicting).unwrap(),
                Some(&tenant_value),
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(message))
                if message.contains("definition disagrees")
        ));
    }

    #[tokio::test]
    async fn generation_resolution_is_request_stable_across_drop_publication() {
        let runtime = VectorIndexDefinition::new_node(
            "Document",
            "embedding",
            2,
            VectorDistanceMetric::Cosine,
        )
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
        let stable = stable.request_read_view().unwrap();
        assert!(matches!(
            resolve_vector_generation::<crate::search::vector::distance::Cosine>(
                stable, &canonical, None,
            )
            .await
            .unwrap(),
            VectorSearchTarget::Generation { .. }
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
            resolve_vector_generation::<crate::search::vector::distance::Cosine>(
                stable, &canonical, None,
            )
            .await
            .unwrap(),
            VectorSearchTarget::Generation { .. }
        ));
        assert!(matches!(
            resolve_vector_generation::<crate::search::vector::distance::Cosine>(
                db.inner_db().as_ref(),
                &canonical,
                None,
            )
            .await,
            Err(HelixDbError::IndexLifecycleUnavailable {
                family: IndexFamily::Vector,
                reason: IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
            })
        ));
    }

    /// A partitioned vector search refuses a tenant value too long to name a
    /// partition whether or not its canonical record is there: the tenant is
    /// checked before the record.
    #[tokio::test]
    async fn vector_search_refuses_an_oversized_tenant_before_its_canonical_record() {
        let runtime = VectorIndexDefinition::new_node(
            "Document",
            "embedding",
            2,
            VectorDistanceMetric::Cosine,
        )
        .unwrap()
        .with_tenant_property("tenant_id")
        .unwrap();
        let canonical = ValidatedVectorIndexDefinition::try_from_runtime(&runtime).unwrap();
        let token =
            crate::ProcessLocalDatabaseToken::new("vector-search-oversized-tenant").unwrap();
        let db = HelixDB::open_with_process_local_token_for_tests(token)
            .await
            .unwrap();
        let seeded = VectorTenantPartition::try_new(encode_index_partition_value(
            &DbPropertyValue::String("seed".to_string()),
        ))
        .unwrap();
        let (record, _) = seed_active_vector(&db, &canonical, Some(&seeded)).await;
        db.refresh_runtime_catalog(DataScope::LegacyUnscoped)
            .await
            .unwrap();
        let label = crate::execution::interpreter::test_support::name("Document");
        let property = crate::execution::interpreter::test_support::name("embedding");
        let index = helix_planner::ir::SearchIndexPlan {
            index_id: crate::execution::interpreter::test_support::name(
                &crate::encoding::v2::keys::indexes::vector::names::vector_index_name(
                    crate::config::VectorElementType::Node,
                    "Document",
                    "embedding",
                ),
            ),
            tenant: helix_planner::ir::SearchTenantPlan::ScopedValue {
                property: crate::execution::interpreter::test_support::name("tenant_id"),
                value: helix_planner::ir::SearchTenantValuePlan::new(
                    helix_planner::ir::PropertyInputPlan::Value(
                        helix_ast::value::PropertyValue::from(
                            "t".repeat(crate::index_lifecycle::work::MAX_LENGTH_DELIMITED_FIELD),
                        ),
                    ),
                )
                .unwrap(),
            },
        };
        let query = helix_planner::ir::VectorQueryInputPlan::Vector(
            helix_planner::ir::SearchVector::new(vec![1.0, 0.0]).unwrap(),
        );
        let limit = helix_planner::ir::SearchLimitPlan::Literal(std::num::NonZeroUsize::MIN);
        for present in [true, false] {
            if !present {
                db.inner_db()
                    .delete(
                        ManagedIndexKey::Data {
                            scope: DataScope::LegacyUnscoped,
                            kind: ScopedKey::index_record(record.identity().clone()),
                        }
                        .to_bytes(),
                    )
                    .await
                    .unwrap();
            }
            let mut context = ExecutionContext::new(&db, ParamBindings::default());
            context.enable_request_read_view().await.unwrap();
            let result = context
                .vector_search_results(
                    crate::config::VectorElementType::Node,
                    &label,
                    &property,
                    &index,
                    &query,
                    super::super::SearchReadLimit::new(&limit, None),
                )
                .await;
            assert!(
                matches!(
                    &result,
                    Err(HelixDbError::IndexCatalogCorruption(message))
                        if message.contains("tenant partition")
                ),
                "record present: {present}: {result:?}"
            );
        }
    }

    #[tokio::test]
    async fn absent_vector_tenant_requires_active_canonical_authority() {
        let runtime = VectorIndexDefinition::new_node(
            "Document",
            "embedding",
            2,
            VectorDistanceMetric::Cosine,
        )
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
            resolve_vector_generation::<crate::search::vector::distance::Cosine>(
                missing_context.request_read_view().unwrap(),
                &canonical,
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
            resolve_vector_generation::<crate::search::vector::distance::Cosine>(
                context.request_read_view().unwrap(),
                &canonical,
                Some(&DbPropertyValue::Null),
            )
            .await
            .unwrap(),
            VectorSearchTarget::NoPartition
        ));
    }

    /// The partition of tenant `"t"`.
    fn tenant_partition() -> TextPartition {
        TextPartition::try_tenant_value(encode_index_partition_value(&DbPropertyValue::from("t")))
            .unwrap()
    }

    /// `count` pending nodes; node `id` sits at `(id % 97, 0)`, so distances
    /// tie across many IDs. Every seventh is deleted and every eleventh moved
    /// to another tenant partition.
    fn pending_nodes(count: u64) -> super::super::pending::PendingSelection {
        let other = tenant_partition();
        super::super::pending::PendingSelection::strong_for_tests(
            crate::index_lifecycle::queue::QueueTarget::new(
                crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
                IndexId::new(1).unwrap(),
                IndexGenerationId::new(1).unwrap(),
            ),
            (0..count)
                .map(|id| super::super::pending::PendingEntity {
                    entity: IndexEntity {
                        kind: IndexElementKind::Node,
                        id: IndexEntityId::new(id),
                    },
                    latest: (id % 7 != 0).then(|| {
                        (
                            if id % 11 == 0 {
                                other.clone()
                            } else {
                                TextPartition::Unpartitioned
                            },
                            super::super::pending::PendingValue::Vector(std::sync::Arc::from([
                                (id % 97) as f32,
                                0.0,
                            ])),
                        )
                    }),
                })
                .collect(),
        )
    }

    /// The `k` best of every eligible pending node, scored in one pass.
    fn brute_force(
        selection: &super::super::pending::PendingSelection,
        k: usize,
        candidates: Option<&RestrictedVectorCandidates>,
    ) -> Vec<crate::search::vector::SearchResult> {
        let mut all = crate::search::vector::score_exact_in_memory::<Euclidean>(
            &[0.0, 0.0],
            crate::search::vector::VectorDimension::try_new(2).unwrap(),
            selection.entities().iter().filter_map(|pending| {
                let Some((
                    TextPartition::Unpartitioned,
                    super::super::pending::PendingValue::Vector(vector),
                )) = &pending.latest
                else {
                    return None;
                };
                let id = pending.entity.id.get();
                candidates
                    .is_none_or(|candidates| candidates.contains(id))
                    .then_some((id, &vector[..]))
            }),
        )
        .unwrap();
        all.truncate(k);
        all
    }

    /// Keeping the `k` best across scoring chunks returns exactly what
    /// scoring every pending vector at once and truncating returns, ties
    /// broken by entity ID, with partitions, deletions, and a traversal
    /// restriction applied.
    #[tokio::test]
    async fn pending_scoring_keeps_exactly_the_k_best_across_chunks() {
        let definition = crate::config::VectorIndexDefinition::new_node(
            "Doc",
            "embedding",
            2,
            VectorDistanceMetric::Euclidean,
        )
        .unwrap();
        let control = crate::execution_control::ExecutionControl::unlimited();
        let count = 3 * PENDING_SCORE_CHUNK as u64 + 17;
        let selection = pending_nodes(count);
        let restricted =
            RestrictedVectorCandidates::from_ids((0..count).filter(|id| id % 3 != 0)).unwrap();
        for candidates in [None, Some(&restricted)] {
            for k in [1, 2, 96, 800, PENDING_SCORE_CHUNK + 1, count as usize] {
                let scored = score_pending_vectors::<Euclidean>(
                    &control,
                    &definition,
                    &TextPartition::Unpartitioned,
                    &[0.0, 0.0],
                    k,
                    candidates,
                    &selection,
                )
                .await
                .unwrap();
                assert_eq!(
                    scored,
                    brute_force(&selection, k, candidates),
                    "k {k}, restricted {}",
                    candidates.is_some()
                );
            }
        }

        // A tenant search scores only its own partition.
        let scored = score_pending_vectors::<Euclidean>(
            &control,
            &definition,
            &tenant_partition(),
            &[0.0, 0.0],
            usize::MAX,
            None,
            &selection,
        )
        .await
        .unwrap();
        assert!(!scored.is_empty());
        assert!(scored
            .iter()
            .all(|result| result.entity_id() % 11 == 0 && result.entity_id() % 7 != 0));
        // An expired request scores nothing.
        let error = score_pending_vectors::<Euclidean>(
            &crate::execution_control::ExecutionControl::from_timeout(std::time::Duration::ZERO),
            &definition,
            &TextPartition::Unpartitioned,
            &[0.0, 0.0],
            10,
            None,
            &selection,
        )
        .await
        .expect_err("an expired request stops");
        assert!(matches!(error, HelixDbError::QueryDeadlineExceeded));
    }

    /// A target without a physical namespace reads no physical rows: no
    /// partition finds nothing, and a partition without a namespace finds
    /// only its pending vectors.
    #[tokio::test]
    async fn targets_without_a_namespace_read_no_physical_rows() {
        let database = HelixDB::open_with_object_store_for_tests(
            "vector-query-targets-without-namespace",
            Arc::new(InMemory::new()),
        )
        .await
        .unwrap();
        let context = ExecutionContext::new(&database, ParamBindings::default());
        let definition =
            VectorIndexDefinition::new_node("Doc", "embedding", 2, VectorDistanceMetric::Euclidean)
                .unwrap();
        let request = VectorQuery {
            definition: &definition,
            tenant_value: None,
            query: &[0.0, 0.0],
            k: 10,
            candidates: None,
        };
        for (target, pending_ids) in [
            (VectorSearchTarget::NoPartition, Vec::new()),
            (
                VectorSearchTarget::PendingOnly(
                    VectorTenantPartition::try_from_partition(tenant_partition()).unwrap(),
                ),
                vec![11, 22, 33, 44, 55],
            ),
        ] {
            for pending in [None, Some(pending_nodes(64))] {
                let expected = match pending {
                    Some(_) => pending_ids.clone(),
                    None => Vec::new(),
                };
                let found = context
                    .overlaid_results::<Euclidean>(
                        database.inner_db().as_ref(),
                        VectorReadVisibility::Unavailable,
                        &target,
                        &request,
                        pending,
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    found
                        .into_iter()
                        .map(SearchResult::entity_id)
                        .collect::<Vec<_>>(),
                    expected
                );
            }
        }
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
            crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(physical_name),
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

        assert!(matches!(
            search_physical::<crate::search::vector::distance::Cosine>(&context, writer.inner_db().as_ref(), VectorReadVisibility::Unavailable, &generation, &[1.0, 0.0], 1, None).await,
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
            crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(physical_name),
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

        assert!(matches!(
            search_physical::<crate::search::vector::distance::Cosine>(&context, writer.inner_db().as_ref(), VectorReadVisibility::Unavailable, &generation, &[1.0, 0.0], 1, None).await,
            Err(HelixDbError::InvariantViolation(message))
                if message.contains("validated vector read factory rejected generation")
        ));
    }

    #[tokio::test]
    async fn managed_vector_search_rejects_descriptor_metadata_dimension_mismatch() {
        let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
        let writer = HelixDB::open_with_object_store_for_tests(
            "search-storage-managed-dimension",
            object_store,
        )
        .await
        .unwrap();
        let index = crate::search::vector::test_support::index::<
            crate::search::vector::distance::Cosine,
        >("managed-vector", 2);
        let txn = writer
            .inner_db()
            .begin(slatedb::IsolationLevel::Snapshot)
            .unwrap();
        index
            .stage_create(
                &crate::search::vector::MeasuredVectorTransaction::new(&txn),
                crate::search::vector::VectorIndexConfig::new("managed-vector", "embedding", 2),
            )
            .await
            .unwrap();
        txn.commit().await.unwrap();
        let identity = VectorGenerationIdentity::try_new(
            DataScope::LegacyUnscoped,
            0x33,
            "managed-vector".to_string(),
            crate::encoding::v2::keys::indexes::vector::names::index_id_from_name("managed-vector"),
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
        assert!(matches!(
            search_physical::<crate::search::vector::distance::Cosine>(&context, writer.inner_db().as_ref(), VectorReadVisibility::Unavailable, &generation, &[1.0, 0.0], 1, None).await,
            Err(HelixDbError::InvariantViolation(message))
                if message.contains("metadata contract mismatch")
        ));
    }

    /// Commits a two-component Cosine namespace under `physical_name` that
    /// holds entity 7, and returns its generation and metadata key.
    async fn stored_vector_generation(
        writer: &HelixDB,
        physical_name: &str,
        index_id: u64,
    ) -> (ValidatedVectorGenerationHandle, Bytes) {
        let identity = VectorGenerationIdentity::try_new(
            DataScope::LegacyUnscoped,
            index_id,
            physical_name.to_string(),
            crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(physical_name),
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
        let index = crate::search::vector::test_support::index::<
            crate::search::vector::distance::Cosine,
        >(physical_name, 2);
        let transaction = writer
            .inner_db()
            .begin(slatedb::IsolationLevel::Snapshot)
            .unwrap();
        let write = crate::search::vector::MeasuredVectorTransaction::new(&transaction);
        index
            .stage_create(
                &write,
                crate::search::vector::VectorIndexConfig::from_v2_definition(
                    generation.definition(),
                    physical_name,
                ),
            )
            .await
            .unwrap();
        crate::search::vector::test_support::upsert(&index, &write, 7, &[1.0, 0.0], None)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        let metadata_key = crate::encoding::v2::keys::DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: crate::encoding::v2::keys::DataKeyKind::Vector(
                crate::encoding::v2::keys::indexes::vector::VectorKey::IndexMetadata(
                    crate::encoding::v2::keys::indexes::vector::VectorIndexMetadataKey::new(
                        generation.physical_index_id(),
                    ),
                ),
            ),
        }
        .to_bytes();
        (generation, metadata_key)
    }

    /// Runs the unrestricted search and the search restricted to `candidates`.
    async fn search_both_ways(
        writer: &HelixDB,
        generation: &ValidatedVectorGenerationHandle,
        query: &[f32],
        k: usize,
        candidates: &RestrictedVectorCandidates,
    ) -> [Result<Vec<search::vector::SearchResult>>; 2] {
        let context = ExecutionContext::new(writer, ParamBindings::default());
        [
            search_physical::<crate::search::vector::distance::Cosine>(
                &context,
                writer.inner_db().as_ref(),
                VectorReadVisibility::Unavailable,
                generation,
                query,
                k,
                None,
            )
            .await,
            search_physical::<crate::search::vector::distance::Cosine>(
                &context,
                writer.inner_db().as_ref(),
                VectorReadVisibility::Unavailable,
                generation,
                query,
                k,
                Some(candidates),
            )
            .await,
        ]
    }

    const MISSING_METADATA: &str = "managed vector ownership references missing physical metadata";
    const CONTRACT_MISMATCH: &str =
        "managed vector descriptor and physical metadata contract mismatch";

    #[tokio::test]
    async fn managed_vector_search_rejects_each_changed_contract_field() {
        let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
        let writer = HelixDB::open_with_object_store_for_tests(
            "search-storage-contract-fields",
            object_store,
        )
        .await
        .unwrap();
        let physical_name = "contract-fields-physical";
        let (generation, metadata_key) =
            stored_vector_generation(&writer, physical_name, 0x61).await;
        let stored = writer.inner_db().get(&metadata_key).await.unwrap().unwrap();
        let metadata = || {
            crate::encoding::v2::values::indexes::vector::metadata::decode_metadata(&stored)
                .unwrap()
        };
        let candidates = RestrictedVectorCandidates::from_ids([7]).unwrap();
        for result in search_both_ways(&writer, &generation, &[1.0, 0.0], 1, &candidates).await {
            assert_eq!(result.unwrap()[0].entity_id(), 7);
        }

        for (field, change) in crate::search::vector::test_support::CONTRACT_FIELD_CHANGES {
            let mut changed = metadata();
            change(&mut changed.config);
            writer
                .inner_db()
                .put(
                    &metadata_key,
                    crate::encoding::v2::values::indexes::vector::metadata::encode_metadata(
                        &changed,
                    )
                    .as_slice(),
                )
                .await
                .unwrap();
            for result in search_both_ways(&writer, &generation, &[1.0, 0.0], 1, &candidates).await
            {
                assert!(
                    matches!(
                        &result,
                        Err(HelixDbError::InvariantViolation(message))
                            if message == CONTRACT_MISMATCH
                    ),
                    "{field}: {result:?}"
                );
            }
        }

        // A row that names another index is refused by the metadata read,
        // before its contract is compared.
        let mut renamed = metadata();
        renamed.config.index_name = "another-physical-name".to_string();
        writer
            .inner_db()
            .put(
                &metadata_key,
                crate::encoding::v2::values::indexes::vector::metadata::encode_metadata(&renamed)
                    .as_slice(),
            )
            .await
            .unwrap();
        for result in search_both_ways(&writer, &generation, &[1.0, 0.0], 1, &candidates).await {
            assert!(
                matches!(
                    &result,
                    Err(HelixDbError::Config(message))
                        if message == "Vector index id collision: requested \
                            'contract-fields-physical', stored 'another-physical-name'"
                ),
                "{result:?}"
            );
        }

        // A row whose graph state contradicts itself is refused the same way.
        let mut contradictory = metadata();
        contradictory.entry_point = None;
        contradictory.max_layer = 1;
        writer
            .inner_db()
            .put(
                &metadata_key,
                crate::encoding::v2::values::indexes::vector::metadata::encode_metadata(
                    &contradictory,
                )
                .as_slice(),
            )
            .await
            .unwrap();
        for result in search_both_ways(&writer, &generation, &[1.0, 0.0], 1, &candidates).await {
            assert!(
                matches!(
                    &result,
                    Err(HelixDbError::InvalidVectorConfig(
                        crate::search::vector::VectorConfigError::MissingEntryPointForPopulatedLayer {
                            max_layer: 1
                        }
                    ))
                ),
                "{result:?}"
            );
        }
    }

    #[tokio::test]
    async fn managed_vector_search_checks_metadata_before_its_arguments() {
        let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
        let writer = HelixDB::open_with_object_store_for_tests(
            "search-storage-metadata-precedence",
            object_store,
        )
        .await
        .unwrap();
        let (generation, metadata_key) =
            stored_vector_generation(&writer, "metadata-precedence-physical", 0x62).await;
        let stored = writer.inner_db().get(&metadata_key).await.unwrap().unwrap();
        let present = RestrictedVectorCandidates::from_ids([7]).unwrap();
        let none = RestrictedVectorCandidates::from_ids([]).unwrap();

        // With sound metadata each argument is refused for its own reason,
        // and an empty candidate set finds nothing.
        for result in search_both_ways(&writer, &generation, &[1.0, 0.0], 0, &present).await {
            assert!(
                matches!(&result, Err(HelixDbError::InvalidVectorConfig(_))),
                "{result:?}"
            );
        }
        for result in search_both_ways(&writer, &generation, &[1.0], 1, &present).await {
            assert!(
                matches!(
                    &result,
                    Err(HelixDbError::InvalidVector(
                        crate::search::vector::VectorValidationError::DimensionMismatch(
                            crate::search::vector::VectorDimensionMismatch {
                                expected: 2,
                                actual: 1
                            }
                        )
                    ))
                ),
                "{result:?}"
            );
        }
        let [unrestricted, restricted] =
            search_both_ways(&writer, &generation, &[1.0], 1, &none).await;
        assert!(matches!(unrestricted, Err(HelixDbError::InvalidVector(_))));
        assert!(restricted.unwrap().is_empty());

        // Metadata of another contract wins over every argument error and
        // over the empty candidate set.
        let mut changed =
            crate::encoding::v2::values::indexes::vector::metadata::decode_metadata(&stored)
                .unwrap();
        changed.config.m0 += 1;
        writer
            .inner_db()
            .put(
                &metadata_key,
                crate::encoding::v2::values::indexes::vector::metadata::encode_metadata(&changed)
                    .as_slice(),
            )
            .await
            .unwrap();
        for (query, k, candidates) in [
            (&[1.0, 0.0][..], 0, &present),
            (&[1.0][..], 1, &present),
            (&[1.0, 0.0][..], 1, &none),
        ] {
            for result in search_both_ways(&writer, &generation, query, k, candidates).await {
                assert!(
                    matches!(
                        &result,
                        Err(HelixDbError::InvariantViolation(message))
                            if message == CONTRACT_MISMATCH
                    ),
                    "{result:?}"
                );
            }
        }

        // So does missing metadata.
        writer.inner_db().delete(&metadata_key).await.unwrap();
        for (query, k, candidates) in [
            (&[1.0, 0.0][..], 1, &present),
            (&[1.0, 0.0][..], 0, &present),
            (&[1.0][..], 1, &present),
            (&[1.0, 0.0][..], 1, &none),
        ] {
            for result in search_both_ways(&writer, &generation, query, k, candidates).await {
                assert!(
                    matches!(
                        &result,
                        Err(HelixDbError::InvariantViolation(message))
                            if message == MISSING_METADATA
                    ),
                    "{result:?}"
                );
            }
        }

        // An index that holds nothing answers every well-formed search with
        // no result.
        let empty = crate::search::vector::VectorIndexMetadata::new(
            crate::search::vector::VectorIndexConfig::from_v2_definition(
                generation.definition(),
                generation.physical_name(),
            ),
        );
        writer
            .inner_db()
            .put(
                &metadata_key,
                crate::encoding::v2::values::indexes::vector::metadata::encode_metadata(&empty)
                    .as_slice(),
            )
            .await
            .unwrap();
        for result in search_both_ways(&writer, &generation, &[1.0, 0.0], 1, &present).await {
            assert!(result.unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn managed_vector_search_orders_its_argument_checks() {
        let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
        let writer = HelixDB::open_with_object_store_for_tests(
            "search-storage-argument-order",
            object_store,
        )
        .await
        .unwrap();
        let (generation, metadata_key) =
            stored_vector_generation(&writer, "argument-order-physical", 0x63).await;
        let oversized = 801;
        let many = RestrictedVectorCandidates::from_ids(1..=oversized as u64).unwrap();
        let too_many_results = "restricted vector search result count must be at most 800, got 801";
        let wrong_dimension = |result: &Result<Vec<search::vector::SearchResult>>| {
            matches!(
                result,
                Err(HelixDbError::InvalidVector(
                    crate::search::vector::VectorValidationError::DimensionMismatch(
                        crate::search::vector::VectorDimensionMismatch {
                            expected: 2,
                            actual: 1
                        }
                    )
                ))
            )
        };

        // A restricted search refuses an oversized result count before it
        // looks at the query; an unrestricted one has no such limit.
        let [unrestricted, restricted] =
            search_both_ways(&writer, &generation, &[1.0], oversized, &many).await;
        assert!(wrong_dimension(&unrestricted), "{unrestricted:?}");
        assert!(
            matches!(&restricted, Err(HelixDbError::Query(message)) if message == too_many_results),
            "{restricted:?}"
        );
        let [unrestricted, restricted] =
            search_both_ways(&writer, &generation, &[1.0, 0.0], oversized, &many).await;
        assert_eq!(unrestricted.unwrap()[0].entity_id(), 7);
        assert!(
            matches!(&restricted, Err(HelixDbError::Query(message)) if message == too_many_results),
            "{restricted:?}"
        );

        // An index that holds nothing still refuses each bad argument.
        let empty = crate::search::vector::VectorIndexMetadata::new(
            crate::search::vector::VectorIndexConfig::from_v2_definition(
                generation.definition(),
                generation.physical_name(),
            ),
        );
        writer
            .inner_db()
            .put(
                &metadata_key,
                crate::encoding::v2::values::indexes::vector::metadata::encode_metadata(&empty)
                    .as_slice(),
            )
            .await
            .unwrap();
        let present = RestrictedVectorCandidates::from_ids([7]).unwrap();
        for result in search_both_ways(&writer, &generation, &[1.0], 1, &present).await {
            assert!(wrong_dimension(&result), "{result:?}");
        }
        for result in search_both_ways(&writer, &generation, &[1.0, 0.0], 0, &present).await {
            assert!(
                matches!(&result, Err(HelixDbError::InvalidVectorConfig(_))),
                "{result:?}"
            );
        }
        let [unrestricted, restricted] =
            search_both_ways(&writer, &generation, &[1.0, 0.0], oversized, &many).await;
        assert!(unrestricted.unwrap().is_empty());
        assert!(
            matches!(&restricted, Err(HelixDbError::Query(message)) if message == too_many_results),
            "{restricted:?}"
        );
    }

    #[tokio::test]
    async fn managed_vector_search_covers_direct_writer_and_reader_views() {
        let token = crate::ProcessLocalDatabaseToken::new("search-storage-direct-vector-views")
            .expect("process-local token validates");
        let writer = HelixDB::open_with_process_local_token_for_tests(token.clone())
            .await
            .unwrap();
        let physical_name = "direct-vector-physical";
        let index = crate::search::vector::test_support::index::<
            crate::search::vector::distance::Cosine,
        >(physical_name, 2)
        .with_scripted_layers(vec![1])
        .unwrap();
        let transaction = writer
            .inner_db()
            .begin(slatedb::IsolationLevel::Snapshot)
            .unwrap();
        index
            .stage_create(
                &crate::search::vector::MeasuredVectorTransaction::new(&transaction),
                crate::search::vector::VectorIndexConfig::new(physical_name, "embedding", 2),
            )
            .await
            .unwrap();
        crate::search::vector::test_support::upsert(
            &index,
            &crate::search::vector::MeasuredVectorTransaction::new(&transaction),
            7,
            &[1.0, 0.0],
            None,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();

        let identity = VectorGenerationIdentity::try_new(
            DataScope::LegacyUnscoped,
            0x34,
            physical_name.to_string(),
            crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(physical_name),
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
        let writer_results = search_physical::<crate::search::vector::distance::Cosine>(
            &writer_context,
            writer.inner_db().as_ref(),
            VectorReadVisibility::Unavailable,
            &generation,
            &[1.0, 0.0],
            1,
            None,
        )
        .await
        .unwrap();
        assert_eq!(writer_results[0].entity_id(), 7);

        writer.inner_db().flush().await.unwrap();
        let reader = HelixDB::open_reader(crate::HelixDbSource::InMemoryToken { token })
            .await
            .unwrap();
        let reader_context = ExecutionContext::new(&reader, ParamBindings::default());
        let HelixStorage::Reader(reader_storage) = reader.storage() else {
            panic!("a reader opens reader storage");
        };
        let reader_results = search_physical::<crate::search::vector::distance::Cosine>(
            &reader_context,
            reader_storage.as_ref(),
            VectorReadVisibility::Unavailable,
            &generation,
            &[1.0, 0.0],
            1,
            None,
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
        let index = crate::search::vector::test_support::index::<
            crate::search::vector::distance::Cosine,
        >(physical_name, 2)
        .with_scripted_layers(vec![1])
        .unwrap();
        let txn = writer
            .inner_db()
            .begin(slatedb::IsolationLevel::Snapshot)
            .unwrap();
        index
            .stage_create(
                &crate::search::vector::MeasuredVectorTransaction::new(&txn),
                crate::search::vector::VectorIndexConfig::new(physical_name, "embedding", 2),
            )
            .await
            .unwrap();
        crate::search::vector::test_support::upsert(
            &index,
            &crate::search::vector::MeasuredVectorTransaction::new(&txn),
            7,
            &[1.0, 0.0],
            None,
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();

        let identity = VectorGenerationIdentity::try_new(
            DataScope::LegacyUnscoped,
            0x44,
            physical_name.to_string(),
            crate::encoding::v2::keys::indexes::vector::names::index_id_from_name(physical_name),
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
        let mut store = crate::search::vector::VectorMemoryStoreBuilder::new(
            DataScope::LegacyUnscoped,
            generation.physical_index_id(),
            snapshot.seq(),
        );
        store.insert_upper_vector(7, Bytes::from_static(b"invalid cached vector row"));
        assert!(
            writer
                .vector_cache_registry()
                .publish_hydrated(&generation, store.build())
                .await
        );
        drop(snapshot);

        let mut context = ExecutionContext::new(&writer, ParamBindings::default());
        context.enable_request_read_view().await.unwrap();
        let view = context.request_read_view().unwrap();
        assert!(matches!(
            search_physical::<crate::search::vector::distance::Cosine>(
                &context,
                view,
                VectorReadVisibility::Comparable(view.comparable_sequence()),
                &generation,
                &[1.0, 0.0],
                1,
                None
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
        let index = crate::search::vector::test_support::index::<
            crate::search::vector::distance::Cosine,
        >("request-vector", 2);
        let create = database
            .inner_db()
            .begin(slatedb::IsolationLevel::Snapshot)
            .unwrap();
        index
            .stage_create(
                &crate::search::vector::MeasuredVectorTransaction::new(&create),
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
        crate::search::vector::test_support::upsert(
            &index,
            &crate::search::vector::MeasuredVectorTransaction::new(&active.txn),
            7,
            &[1.0, 0.0],
            None,
        )
        .await
        .unwrap();

        let identity = VectorGenerationIdentity::try_new(
            DataScope::LegacyUnscoped,
            0x55,
            "request-vector".to_string(),
            crate::encoding::v2::keys::indexes::vector::names::index_id_from_name("request-vector"),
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

        let results = search_physical::<crate::search::vector::distance::Cosine>(
            &context,
            &crate::transaction::Mutation::mutation_view(&context.active_write_tx().unwrap().txn),
            VectorReadVisibility::Unavailable,
            &generation,
            &[1.0, 0.0],
            1,
            None,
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
}
