//! The vector generations an ordinary graph mutation routes its queued work
//! to.
//!
//! Ordinary graph mutations load one [`VectorMutationSet`] from canonical V2
//! records in their serializable transaction and enqueue one complete
//! operation per changed entity for every Building or Active generation.

use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::{
    ActiveIndexHandle, IndexGenerationId, IndexId, IndexOperationId, IndexStateV2,
    ValidatedVectorIndexDefinition,
};

/// One generation and its only legal ordinary-mutation behavior.
#[derive(Debug, Clone)]
struct VectorMutationTarget {
    index_id: IndexId,
    generation: IndexGenerationId,
    definition: ValidatedVectorIndexDefinition,
    mode: VectorMutationMode,
}

/// Lifecycle role of one routed vector generation.
#[derive(Debug, Clone)]
enum VectorMutationMode {
    /// Planner-visible generation the queue worker publishes into.
    Active,
    /// Hidden build, owned by this operation, that scans source rows; queued
    /// work waits for activation.
    Building(IndexOperationId),
}

/// One vector generation selected for queued maintenance.
#[derive(Debug, Clone, Copy)]
pub(crate) struct QueuedVectorTarget<'a> {
    pub(crate) index_id: IndexId,
    pub(crate) generation: IndexGenerationId,
    pub(crate) definition: &'a ValidatedVectorIndexDefinition,
    /// Operation owning a hidden build; `None` for an Active generation.
    pub(crate) build_operation: Option<IndexOperationId>,
}

/// Transaction-local vector generations loaded from canonical records.
#[derive(Debug, Clone, Default)]
pub(crate) struct VectorMutationSet {
    targets: Vec<VectorMutationTarget>,
}

impl VectorMutationSet {
    /// Resolves one routed target for queued maintenance.
    pub(crate) fn queued_target(&self, ordinal: usize) -> Result<QueuedVectorTarget<'_>> {
        let target = self.targets.get(ordinal).ok_or_else(|| {
            corruption("vector mutation route named a target outside its catalog")
        })?;
        Ok(QueuedVectorTarget {
            index_id: target.index_id,
            generation: target.generation,
            definition: &target.definition,
            build_operation: match &target.mode {
                VectorMutationMode::Active => None,
                VectorMutationMode::Building(operation_id) => Some(*operation_id),
            },
        })
    }

    /// Returns an empty set for focused configured-index tests.
    #[cfg(test)]
    pub(crate) const fn empty() -> Self {
        Self {
            targets: Vec::new(),
        }
    }

    /// Counts classified records for the one-scan catalog contract.
    #[cfg(test)]
    pub(in crate::index_lifecycle) const fn catalog_entry_count(&self) -> usize {
        self.targets.len()
    }

    /// Classifies one same-snapshot canonical vector record whose vector
    /// `definition` the caller read from that record.
    pub(in crate::index_lifecycle) fn include_catalog_entry(
        &mut self,
        entry: crate::index_lifecycle::mutation_catalog::MutationCatalogEntry<'_>,
        definition: &ValidatedVectorIndexDefinition,
    ) -> Result<usize> {
        let (record, mode) = match entry {
            crate::index_lifecycle::mutation_catalog::MutationCatalogEntry::Building(record) => {
                let IndexStateV2::Building {
                    build_operation_id, ..
                } = record.state()
                else {
                    return Err(corruption("hidden vector mutation target is not building"));
                };
                (record, VectorMutationMode::Building(*build_operation_id))
            }
            crate::index_lifecycle::mutation_catalog::MutationCatalogEntry::Active {
                record,
                handle,
            } => {
                if !matches!(handle, ActiveIndexHandle::Vector { .. }) {
                    return Err(corruption(
                        "active vector record carried another family handle",
                    ));
                }
                (record, VectorMutationMode::Active)
            }
        };
        let ordinal = self.targets.len();
        self.targets.push(VectorMutationTarget {
            index_id: record.index_id(),
            generation: record.state().generation(),
            definition: definition.clone(),
            mode,
        });
        Ok(ordinal)
    }
}

fn corruption(reason: impl Into<String>) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(reason.into())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use slatedb::object_store::memory::InMemory;
    use slatedb::{Db, DbTransaction, IsolationLevel};

    use bytes::Bytes;

    use super::super::document::tests::{property, validated_definition};
    use super::super::document::vector_partition;
    use super::super::{publication, vector_document, VectorBuildCache};
    use super::*;
    use crate::config::SearchIndexBackfillLimits;
    use crate::encoding::property::property_value::PropertyValue;
    use crate::encoding::property::Property;
    use crate::encoding::v2::keys::indexes::vector::{VectorKey, VectorStorageLane};
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::encoding::v2::keys::ManagedIndexKey as IndexKey;
    use crate::encoding::v2::keys::{
        DataKey, DataKeyKind, GlobalKey, ScopedKey, VectorPartitionMappingKey,
    };
    use crate::encoding::v2::values::encode_build_delta;
    use crate::index_lifecycle::queue::publication::VectorPublicationResources;
    use crate::index_lifecycle::queue::storage::AcknowledgementOutput;
    use crate::index_lifecycle::repository;
    use crate::index_lifecycle::work::{
        CoalescedBuildDeltaState, CoalescedBuildDeltaValue, VectorTenantPartition,
    };
    use crate::index_lifecycle::{
        IndexElementKind, IndexEntityId, VectorPhysicalIndexId, VectorPhysicalLayout,
    };
    use crate::search::vector::{self, Distance, VectorCacheWriteSet, VectorDistanceMetric};

    fn scoped_index_key(scope: DataScope, logical: ScopedKey) -> Bytes {
        IndexKey::Data {
            scope,
            kind: logical,
        }
        .to_bytes()
    }
    use crate::encoding::v2::values::encode_metadata_value;
    use crate::index_lifecycle::{
        IndexOperationId, IndexRecordV2, IndexRevision, IndexStateTransition, IndexV2MetadataValue,
        PhysicalGeneration, ValidatedDynamicIndexDefinition, VectorGenerationDescriptor,
        VectorPhysicalIdWatermark,
    };
    use crate::search::vector::{VectorIndex, VectorIndexConfig};

    async fn test_db(name: &str) -> Db {
        let db = Db::builder(name, Arc::new(InMemory::new()))
            .with_settings(slatedb::Settings {
                flush_interval: Some(std::time::Duration::from_millis(1)),
                ..slatedb::Settings::default()
            })
            .build()
            .await
            .expect("in-memory vector lifecycle database opens");
        crate::migrations::startup::bootstrap_writer(&db)
            .await
            .expect("empty writer bootstraps V2 metadata");
        db
    }

    /// One complete entity transition, as the queue producer derives it.
    #[derive(Clone, Copy)]
    struct VectorEntityMutation<'a> {
        entity_id: u64,
        before: &'a [Property],
        after: &'a [Property],
    }

    impl<'a> VectorEntityMutation<'a> {
        const fn new(
            _kind: IndexElementKind,
            entity_id: u64,
            before: &'a [Property],
            after: &'a [Property],
        ) -> Self {
            Self {
                entity_id,
                before,
                after,
            }
        }
    }

    /// Publishes one transaction's entity transitions into an Active target
    /// through queued publication staging, the only production writer
    /// of Active vector rows, with no acknowledgement beside them.
    async fn maintain_entities(
        db: &Db,
        transaction: &DbTransaction,
        target: &ActiveTarget,
        cache_writes: &VectorCacheWriteSet,
        entities: &[VectorEntityMutation<'_>],
    ) -> Result<()> {
        let resources = VectorPublicationResources {
            cache_registry: Arc::new(vector::VectorCacheRegistry::default()),
            simhasher_registry: Arc::new(vector::SimHasherRegistry::default()),
            batch_reads: crate::batch_reads::BatchReads::Single,
            planning_cache: Arc::new(VectorBuildCache::new(
                SearchIndexBackfillLimits::default().vector_build_cache_bytes(),
            )),
            presearch_workers: None,
        };
        let mut effects = Vec::new();
        for entity in entities {
            let before = vector_document(&target.definition, entity.before)?;
            let after = vector_document(&target.definition, entity.after)?;
            if before == after {
                // The producer queues nothing for an unchanged document.
                continue;
            }
            effects.push(publication::QueuedVectorEffect {
                entity_id: IndexEntityId::new(entity.entity_id),
                stale: before
                    .map(|document| document.partition)
                    .into_iter()
                    .collect(),
                replacement: after
                    .map(|document| {
                        crate::encoding::v2::values::indexes::operation_queue::QueuedVectorReplacement::try_new(
                            document.partition,
                            document.vector.into(),
                        )
                    })
                    .transpose()
                    .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?,
            });
        }
        let Some(expected) = NonZeroUsize::new(effects.len()) else {
            return Ok(());
        };
        let ActiveIndexHandle::Vector {
            scope,
            index_id,
            generation,
            ..
        } = &target.handle
        else {
            panic!("an Active vector target projects a vector handle");
        };
        let permit = crate::index_lifecycle::IndexScopeGates::default()
            .publication_permit(crate::index_lifecycle::queue::QueueTarget::new(
                *scope,
                *index_id,
                *generation,
            ))
            .await;
        let staged = match publication::stage_active_effects(
            db,
            transaction,
            &permit,
            &target.handle,
            &effects,
            SearchIndexBackfillLimits::default().batch(),
            AcknowledgementOutput {
                operations: 0,
                bytes: 0,
            },
            &resources,
            cache_writes,
            None,
            std::num::NonZeroU64::MIN,
        )
        .await?
        {
            publication::StagedEffects::Prefix { staged, .. } => staged,
            publication::StagedEffects::NoneFits => {
                panic!("every effect fits the default budget")
            }
            publication::StagedEffects::Failed { error, .. } => return Err(error),
        };
        assert_eq!(staged, expected);
        Ok(())
    }

    /// One Active generation a test publishes into through its handle.
    struct ActiveTarget {
        index_id: IndexId,
        generation: IndexGenerationId,
        definition: ValidatedVectorIndexDefinition,
        handle: ActiveIndexHandle,
    }

    fn active_target(
        definition: ValidatedVectorIndexDefinition,
        layout: VectorPhysicalLayout,
    ) -> ActiveTarget {
        let operation_id = IndexOperationId::new_v4();
        let dynamic = ValidatedDynamicIndexDefinition::Vector(definition.clone());
        let record = IndexRecordV2::building(
            IndexId::new(31).unwrap(),
            dynamic,
            IndexRevision::initial(),
            PhysicalGeneration::Vector {
                generation: IndexGenerationId::new(7).unwrap(),
                layout,
                descriptor: VectorGenerationDescriptor::for_definition(&definition),
            },
            operation_id,
        )
        .unwrap()
        .transition(IndexStateTransition::Activate)
        .unwrap();
        let handle = ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &record)
            .expect("active vector projects a handle");
        ActiveTarget {
            index_id: record.index_id(),
            generation: record.state().generation(),
            definition,
            handle,
        }
    }

    /// A hidden build's target carries its owning operation, an Active one
    /// none, and a Building entry whose record is not building fails closed.
    #[test]
    fn routed_targets_carry_a_hidden_build_operation() {
        let definition = validated_definition(None, VectorDistanceMetric::Euclidean);
        let operation_id = IndexOperationId::new_v4();
        let building = IndexRecordV2::building(
            IndexId::new(31).unwrap(),
            ValidatedDynamicIndexDefinition::Vector(definition.clone()),
            IndexRevision::initial(),
            PhysicalGeneration::Vector {
                generation: IndexGenerationId::new(7).unwrap(),
                layout: VectorPhysicalLayout::Unpartitioned {
                    physical_index_id: VectorPhysicalIndexId::new(45).unwrap(),
                },
                descriptor: VectorGenerationDescriptor::for_definition(&definition),
            },
            operation_id,
        )
        .unwrap();
        let active = building
            .clone()
            .transition(IndexStateTransition::Activate)
            .unwrap();
        let handle =
            ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &active).unwrap();
        let mut routed = VectorMutationSet::default();
        let hidden = routed
            .include_catalog_entry(
                crate::index_lifecycle::mutation_catalog::MutationCatalogEntry::Building(&building),
                &definition,
            )
            .unwrap();
        let published = routed
            .include_catalog_entry(
                crate::index_lifecycle::mutation_catalog::MutationCatalogEntry::Active {
                    record: &active,
                    handle: &handle,
                },
                &definition,
            )
            .unwrap();
        assert_eq!(
            routed.queued_target(hidden).unwrap().build_operation,
            Some(operation_id)
        );
        assert_eq!(
            routed.queued_target(published).unwrap().build_operation,
            None
        );
        assert!(matches!(
            routed.include_catalog_entry(
                crate::index_lifecycle::mutation_catalog::MutationCatalogEntry::Building(&active),
                &definition,
            ),
            Err(HelixDbError::IndexCatalogCorruption(reason)) if reason.contains("not building")
        ));
    }

    /// Exercises one unpartitioned active generation through insert and removal.
    async fn exercise_active_unpartitioned_metric<D: Distance>(
        db_name: &str,
        metric: VectorDistanceMetric,
        physical_index_id: VectorPhysicalIndexId,
    ) {
        let db = test_db(db_name).await;
        let target = active_target(
            validated_definition(None, metric),
            VectorPhysicalLayout::Unpartitioned { physical_index_id },
        );
        let generation = vector::ValidatedVectorGenerationHandle::try_from_active::<D>(
            &target.handle,
            physical_index_id,
        )
        .unwrap();
        let index = VectorIndex::<D>::from_generation(&generation, Arc::default());
        let create = db.begin(IsolationLevel::Snapshot).unwrap();
        index
            .stage_create(
                &crate::search::vector::MeasuredVectorTransaction::new(&create),
                VectorIndexConfig::from_v2_definition(
                    &target.definition,
                    generation.physical_name(),
                ),
            )
            .await
            .unwrap();
        create.commit().await.unwrap();

        let cache_writes = VectorCacheWriteSet::default();
        let properties = vec![
            property("$label", PropertyValue::String("Document".to_string())),
            property("embedding", PropertyValue::F32Array(vec![1.0, 2.0, 3.0])),
        ];
        let insert = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &insert,
            &target,
            &cache_writes,
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                9,
                &[],
                &properties,
            )],
        )
        .await
        .unwrap();
        insert.commit().await.unwrap();
        assert!(index.get_item(&db, 9).await.unwrap().is_some());

        let delete = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &delete,
            &target,
            &cache_writes,
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                9,
                &properties,
                &[],
            )],
        )
        .await
        .unwrap();
        delete.commit().await.unwrap();
        assert!(index.get_item(&db, 9).await.unwrap().is_none());
        db.close().await.unwrap();
    }

    /// Covers active insert/remove dispatch for every supported distance metric.
    #[tokio::test]
    async fn active_unpartitioned_mutations_cover_every_distance_metric() {
        exercise_active_unpartitioned_metric::<vector::distance::Cosine>(
            "vector-active-unpartitioned-cosine",
            VectorDistanceMetric::Cosine,
            VectorPhysicalIndexId::new(41).unwrap(),
        )
        .await;
        exercise_active_unpartitioned_metric::<vector::distance::Euclidean>(
            "vector-active-unpartitioned-euclidean",
            VectorDistanceMetric::Euclidean,
            VectorPhysicalIndexId::new(42).unwrap(),
        )
        .await;
        exercise_active_unpartitioned_metric::<vector::distance::Manhattan>(
            "vector-active-unpartitioned-manhattan",
            VectorDistanceMetric::Manhattan,
            VectorPhysicalIndexId::new(43).unwrap(),
        )
        .await;
    }

    /// Plans every effect of one batch in one publication transaction: later
    /// effects see earlier ones, and the transaction reads its own writes.
    #[tokio::test]
    async fn one_publication_stages_a_batch_of_inserts_updates_and_deletes() {
        let db = test_db("vector-active-publication-batch").await;
        let physical_index_id = VectorPhysicalIndexId::new(44).unwrap();
        let target = active_target(
            validated_definition(None, VectorDistanceMetric::Euclidean),
            VectorPhysicalLayout::Unpartitioned { physical_index_id },
        );
        let generation = vector::ValidatedVectorGenerationHandle::try_from_active::<
            vector::distance::Euclidean,
        >(&target.handle, physical_index_id)
        .unwrap();
        let index = VectorIndex::<vector::distance::Euclidean>::from_generation(
            &generation,
            Arc::default(),
        );
        let create = db.begin(IsolationLevel::Snapshot).unwrap();
        index
            .stage_create(
                &crate::search::vector::MeasuredVectorTransaction::new(&create),
                VectorIndexConfig::from_v2_definition(
                    &target.definition,
                    generation.physical_name(),
                ),
            )
            .await
            .unwrap();
        create.commit().await.unwrap();

        let cache_writes = VectorCacheWriteSet::default();
        let document = |vector: [f32; 3]| {
            vec![
                property("$label", PropertyValue::String("Document".to_string())),
                property("embedding", PropertyValue::F32Array(vector.to_vec())),
            ]
        };
        let first = document([1.0, 0.0, 0.0]);
        let second = document([0.0, 1.0, 0.0]);
        let third = document([0.0, 0.0, 1.0]);
        let replacement = document([1.0, 1.0, 1.0]);
        let insert = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &insert,
            &target,
            &cache_writes,
            &[
                VectorEntityMutation::new(IndexElementKind::Node, 1, &[], &first),
                VectorEntityMutation::new(IndexElementKind::Node, 2, &[], &second),
                VectorEntityMutation::new(IndexElementKind::Node, 3, &[], &third),
            ],
        )
        .await
        .unwrap();
        insert.commit().await.unwrap();
        assert_eq!(index.get_metadata(&db).await.unwrap().unwrap().count, 3);

        let change = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &change,
            &target,
            &cache_writes,
            &[
                VectorEntityMutation::new(IndexElementKind::Node, 1, &first, &replacement),
                VectorEntityMutation::new(IndexElementKind::Node, 2, &second, &[]),
            ],
        )
        .await
        .unwrap();
        assert_eq!(
            index
                .get_item(&change, 1)
                .await
                .unwrap()
                .unwrap()
                .vector
                .to_vec(),
            vec![1.0, 1.0, 1.0],
            "the publication transaction reads its applied plan"
        );
        change.commit().await.unwrap();

        assert_eq!(index.get_metadata(&db).await.unwrap().unwrap().count, 2);
        assert!(index.get_item(&db, 2).await.unwrap().is_none());
        assert!(index.get_item(&db, 3).await.unwrap().is_some());
        db.close().await.unwrap();
    }

    /// Treats deletion of a label-matching tenant row without a vector as no work.
    #[tokio::test]
    async fn active_missing_property_delete_stages_no_partition_work() {
        let db = test_db("vector-active-missing-property-delete").await;
        let definition = validated_definition(Some("account_id"), VectorDistanceMetric::Euclidean);
        let target = active_target(definition, VectorPhysicalLayout::Partitioned);
        let properties = vec![
            property("$label", PropertyValue::String("Document".to_string())),
            property("account_id", PropertyValue::I64(7)),
        ];
        let partition = vector_partition(&target.definition, &properties)
            .unwrap()
            .expect("label and tenant project a partition");
        let partition = VectorTenantPartition::try_from_partition(partition).unwrap();
        let index_id = target.index_id;
        let generation = target.generation;
        let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();

        maintain_entities(
            &db,
            &transaction,
            &target,
            &VectorCacheWriteSet::default(),
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                9,
                &properties,
                &[],
            )],
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
        assert!(repository::load_vector_partition_mapping(
            &db,
            DataScope::LegacyUnscoped,
            index_id,
            generation,
            VectorPhysicalLayout::Partitioned,
            &partition,
        )
        .await
        .unwrap()
        .is_none());
        db.close().await.unwrap();
    }

    /// Tolerates removal from a tenant partition that never materialized:
    /// queued routing can name a state a hidden build never applied.
    #[tokio::test]
    async fn active_tenant_removal_tolerates_a_missing_partition_mapping() {
        let db = test_db("vector-active-missing-tenant-mapping").await;
        let definition = validated_definition(Some("account_id"), VectorDistanceMetric::Euclidean);
        let target = active_target(definition, VectorPhysicalLayout::Partitioned);
        let index_id = target.index_id;
        let generation = target.generation;
        let cache_writes = VectorCacheWriteSet::default();
        let properties = vec![
            property("$label", PropertyValue::String("Document".to_string())),
            property("account_id", PropertyValue::I64(7)),
            property("embedding", PropertyValue::F32Array(vec![1.0, 2.0, 3.0])),
        ];
        let partition = VectorTenantPartition::try_from_partition(
            vector_partition(&target.definition, &properties)
                .unwrap()
                .expect("label and tenant project a partition"),
        )
        .unwrap();
        let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();

        maintain_entities(
            &db,
            &transaction,
            &target,
            &cache_writes,
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                9,
                &properties,
                &[],
            )],
        )
        .await
        .expect("removal from an unmaterialized partition stages nothing");
        assert!(cache_writes.entries().is_empty());
        transaction.commit().await.unwrap();
        assert!(repository::load_vector_partition_mapping(
            &db,
            DataScope::LegacyUnscoped,
            index_id,
            generation,
            VectorPhysicalLayout::Partitioned,
            &partition,
        )
        .await
        .unwrap()
        .is_none());
        db.close().await.unwrap();
    }

    /// Propagates exhausted partition allocation through active upsert resolution.
    #[tokio::test]
    async fn active_tenant_upsert_propagates_physical_id_exhaustion() {
        let db = test_db("vector-active-tenant-id-exhaustion").await;
        db.put(
            IndexKey::Global {
                kind: GlobalKey::VectorPhysicalIdWatermark,
            }
            .to_bytes(),
            encode_metadata_value(&IndexV2MetadataValue::VectorPhysicalIdWatermark(
                VectorPhysicalIdWatermark {
                    next_id: VectorPhysicalIndexId::new(u64::MAX).unwrap(),
                },
            )),
        )
        .await
        .unwrap();
        let definition = validated_definition(Some("account_id"), VectorDistanceMetric::Euclidean);
        let target = active_target(definition, VectorPhysicalLayout::Partitioned);
        let properties = vec![
            property("$label", PropertyValue::String("Document".to_string())),
            property("account_id", PropertyValue::I64(7)),
            property("embedding", PropertyValue::F32Array(vec![1.0, 2.0, 3.0])),
        ];
        let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();

        assert!(matches!(
            maintain_entities(
                &db,
                &transaction,
                &target,
                &VectorCacheWriteSet::default(),
                &[VectorEntityMutation::new(
                    IndexElementKind::Node,
                    9,
                    &[],
                    &properties
                )],
            )
            .await,
            Err(HelixDbError::IdentifierExhausted(
                "vector physical index ID"
            ))
        ));
        drop(transaction);
        db.close().await.unwrap();
    }

    /// Rejects a partition mapping row containing a different V2 value family.
    #[tokio::test]
    async fn active_tenant_upsert_rejects_mistyped_partition_mapping() {
        let db = test_db("vector-active-mistyped-tenant-mapping").await;
        let definition = validated_definition(Some("account_id"), VectorDistanceMetric::Euclidean);
        let target = active_target(definition, VectorPhysicalLayout::Partitioned);
        let properties = vec![
            property("$label", PropertyValue::String("Document".to_string())),
            property("account_id", PropertyValue::I64(7)),
            property("embedding", PropertyValue::F32Array(vec![1.0, 2.0, 3.0])),
        ];
        let document = vector_document(&target.definition, &properties)
            .unwrap()
            .unwrap();
        let partition =
            VectorTenantPartition::try_from_partition(document.partition().clone()).unwrap();
        db.put(
            scoped_index_key(
                DataScope::LegacyUnscoped,
                ScopedKey::VectorPartitionMapping(VectorPartitionMappingKey {
                    index_id: target.index_id,
                    generation: target.generation,
                    partition: partition.fingerprint(),
                }),
            ),
            encode_build_delta(&CoalescedBuildDeltaValue {
                index_id: target.index_id,
                generation: target.generation,
                entity_kind: IndexElementKind::Node,
                entity_id: IndexEntityId::new(9),
                state: CoalescedBuildDeltaState::Marker,
            }),
        )
        .await
        .unwrap();
        let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();

        assert!(matches!(
            maintain_entities(
                &db,
                &transaction,
                &target,
                &VectorCacheWriteSet::default(),
                &[VectorEntityMutation::new(
                    IndexElementKind::Node,
                    9,
                    &[],
                    &properties
                )],
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(_))
        ));
        drop(transaction);
        db.close().await.unwrap();
    }

    /// A namespace at the ID the watermark offers, visible to the publication
    /// transaction itself, is a stale watermark and fails closed.
    #[tokio::test]
    async fn active_tenant_upsert_rejects_preexisting_allocated_physical_index() {
        let db = test_db("vector-active-tenant-physical-collision").await;
        let definition = validated_definition(Some("account_id"), VectorDistanceMetric::Euclidean);
        let target = active_target(definition, VectorPhysicalLayout::Partitioned);
        let physical_index_id = repository::peek_vector_physical_id(&db).await.unwrap();
        let generation = vector::ValidatedVectorGenerationHandle::try_from_active::<
            vector::distance::Euclidean,
        >(&target.handle, physical_index_id)
        .unwrap();
        let index = VectorIndex::<vector::distance::Euclidean>::from_generation(
            &generation,
            Arc::default(),
        );
        let create = db.begin(IsolationLevel::Snapshot).unwrap();
        index
            .stage_create(
                &crate::search::vector::MeasuredVectorTransaction::new(&create),
                VectorIndexConfig::from_v2_definition(
                    &target.definition,
                    generation.physical_name(),
                ),
            )
            .await
            .unwrap();
        create.commit().await.unwrap();
        let properties = vec![
            property("$label", PropertyValue::String("Document".to_string())),
            property("account_id", PropertyValue::I64(7)),
            property("embedding", PropertyValue::F32Array(vec![1.0, 2.0, 3.0])),
        ];
        let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();

        assert!(matches!(
            maintain_entities(
                &db,
                &transaction,
                &target,
                &VectorCacheWriteSet::default(),
                &[VectorEntityMutation::new(
                    IndexElementKind::Node,
                    9,
                    &[],
                    &properties
                )],
            )
            .await,
            Err(HelixDbError::IndexCatalogCorruption(reason)) if reason.contains("watermark")
        ));
        drop(transaction);
        db.close().await.unwrap();
    }

    /// Propagates a missing physical HNSW generation during a tenant move.
    #[tokio::test]
    async fn active_tenant_move_rejects_mapping_without_physical_index() {
        let db = test_db("vector-active-tenant-missing-physical-index").await;
        let definition = validated_definition(Some("account_id"), VectorDistanceMetric::Euclidean);
        let target = active_target(definition, VectorPhysicalLayout::Partitioned);
        let properties = |tenant: i64| {
            vec![
                property("$label", PropertyValue::String("Document".to_string())),
                property("account_id", PropertyValue::I64(tenant)),
                property("embedding", PropertyValue::F32Array(vec![1.0, 2.0, 3.0])),
            ]
        };
        let before = properties(7);
        let after = properties(8);
        let document = vector_document(&target.definition, &before)
            .unwrap()
            .unwrap();
        let partition =
            VectorTenantPartition::try_from_partition(document.partition().clone()).unwrap();
        let mapping = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        repository::stage_vector_partition_mapping(
            &mapping,
            DataScope::LegacyUnscoped,
            target.index_id,
            target.generation,
            VectorPhysicalLayout::Partitioned,
            &partition,
        )
        .await
        .unwrap();
        mapping.commit().await.unwrap();
        let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();

        assert!(maintain_entities(
            &db,
            &transaction,
            &target,
            &VectorCacheWriteSet::default(),
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                9,
                &before,
                &after
            )],
        )
        .await
        .is_err());
        drop(transaction);
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn active_tenant_move_allocates_mapping_with_first_work_and_removes_old_row() {
        let db = test_db("vector-active-tenant-move").await;
        let definition = validated_definition(Some("account_id"), VectorDistanceMetric::Euclidean);
        let target = active_target(definition, VectorPhysicalLayout::Partitioned);
        let cache_writes = VectorCacheWriteSet::default();
        let properties = |tenant: i64, vector: Vec<f32>| {
            vec![
                property("$label", PropertyValue::String("Document".to_string())),
                property("account_id", PropertyValue::I64(tenant)),
                property("embedding", PropertyValue::F32Array(vector)),
            ]
        };
        let first = properties(7, vec![1.0, 2.0, 3.0]);
        let second = properties(8, vec![3.0, 2.0, 1.0]);

        let insert = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &insert,
            &target,
            &cache_writes,
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                19,
                &[],
                &first,
            )],
        )
        .await
        .unwrap();
        insert.commit().await.unwrap();

        let first_document = vector_document(&target.definition, &first)
            .unwrap()
            .unwrap();
        let first_partition =
            VectorTenantPartition::try_from_partition(first_document.partition().clone()).unwrap();
        let first_physical = repository::load_vector_partition_mapping(
            &db,
            DataScope::LegacyUnscoped,
            target.index_id,
            target.generation,
            VectorPhysicalLayout::Partitioned,
            &first_partition,
        )
        .await
        .unwrap()
        .expect("first mutation publishes mapping");
        let first_generation = vector::ValidatedVectorGenerationHandle::try_from_active::<
            vector::distance::Euclidean,
        >(&target.handle, first_physical)
        .unwrap();
        let first_index = VectorIndex::<vector::distance::Euclidean>::from_generation(
            &first_generation,
            Arc::default(),
        );
        assert!(first_index.get_item(&db, 19).await.unwrap().is_some());
        let retained_snapshot = db.snapshot().unwrap();

        let update = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &update,
            &target,
            &cache_writes,
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                19,
                &first,
                &second,
            )],
        )
        .await
        .unwrap();
        update.commit().await.unwrap();
        assert!(first_index.get_item(&db, 19).await.unwrap().is_none());
        assert!(
            first_index
                .get_item(retained_snapshot.as_ref(), 19)
                .await
                .unwrap()
                .is_some(),
            "a reader that predates reclamation retains its SlateDB snapshot"
        );
        assert!(
            repository::load_vector_partition_mapping(
                &db,
                DataScope::LegacyUnscoped,
                target.index_id,
                target.generation,
                VectorPhysicalLayout::Partitioned,
                &first_partition,
            )
            .await
            .unwrap()
            .is_none(),
            "the empty source tenant no longer owns a physical mapping"
        );
        assert!(first_index.get_metadata(&db).await.unwrap().is_none());

        let second_document = vector_document(&target.definition, &second)
            .unwrap()
            .unwrap();
        let second_partition =
            VectorTenantPartition::try_from_partition(second_document.partition().clone()).unwrap();
        let second_physical = repository::load_vector_partition_mapping(
            &db,
            DataScope::LegacyUnscoped,
            target.index_id,
            target.generation,
            VectorPhysicalLayout::Partitioned,
            &second_partition,
        )
        .await
        .unwrap()
        .expect("tenant move publishes destination mapping");
        assert_ne!(first_physical, second_physical);
        let second_generation = vector::ValidatedVectorGenerationHandle::try_from_active::<
            vector::distance::Euclidean,
        >(&target.handle, second_physical)
        .unwrap();
        let second_index = VectorIndex::<vector::distance::Euclidean>::from_generation(
            &second_generation,
            Arc::default(),
        );
        assert!(second_index.get_item(&db, 19).await.unwrap().is_some());
    }

    /// Rows of one physical vector namespace, by key.
    async fn physical_rows(
        db: &Db,
        physical: VectorPhysicalIndexId,
    ) -> std::collections::BTreeMap<Bytes, Bytes> {
        let mut rows = db.scan::<std::ops::RangeFull>(..).await.unwrap();
        let mut physical_rows = std::collections::BTreeMap::new();
        while let Some(row) = rows.next().await.unwrap() {
            let Ok(DataKey::Data {
                kind: DataKeyKind::Vector(key),
                ..
            }) = DataKey::parse_from_slice(DataScope::LegacyUnscoped, &row.key)
            else {
                continue;
            };
            if key.index_id() == physical.get() {
                physical_rows.insert(row.key, row.value);
            }
        }
        physical_rows
    }

    /// The mapped physical namespace, and its index, of the tenant that
    /// `properties` routes to.
    async fn tenant_index(
        db: &Db,
        target: &ActiveTarget,
        active: &ActiveIndexHandle,
        properties: &[Property],
    ) -> (
        VectorPhysicalIndexId,
        VectorIndex<vector::distance::Euclidean>,
    ) {
        let document = vector_document(&target.definition, properties)
            .unwrap()
            .unwrap();
        let partition =
            VectorTenantPartition::try_from_partition(document.partition().clone()).unwrap();
        let physical = repository::load_vector_partition_mapping(
            db,
            DataScope::LegacyUnscoped,
            target.index_id,
            target.generation,
            VectorPhysicalLayout::Partitioned,
            &partition,
        )
        .await
        .unwrap()
        .expect("the tenant is mapped");
        let generation = vector::ValidatedVectorGenerationHandle::try_from_active::<
            vector::distance::Euclidean,
        >(active, physical)
        .unwrap();
        (
            physical,
            VectorIndex::<vector::distance::Euclidean>::from_generation(
                &generation,
                Arc::default(),
            ),
        )
    }

    /// A tenant move whose destination already holds the entity's exact
    /// vector at its layer skips only that upsert: the entity still leaves
    /// the stale tenant, and no destination row changes.
    #[tokio::test]
    async fn active_tenant_move_onto_its_indexed_state_still_removes_the_stale_tenant() {
        let db = test_db("vector-active-tenant-move-replay").await;
        let definition = validated_definition(Some("account_id"), VectorDistanceMetric::Euclidean);
        let target = active_target(definition, VectorPhysicalLayout::Partitioned);
        let cache_writes = VectorCacheWriteSet::default();
        let properties = |tenant: i64, vector: Vec<f32>| {
            vec![
                property("$label", PropertyValue::String("Document".to_string())),
                property("account_id", PropertyValue::I64(tenant)),
                property("embedding", PropertyValue::F32Array(vector)),
            ]
        };
        let stale = properties(7, vec![1.0, 2.0, 3.0]);
        let moved = properties(8, vec![1.0, 2.0, 3.0]);
        let neighbor = properties(7, vec![3.0, 2.0, 1.0]);
        let fillers = (0..40_u16)
            .map(|index| properties(8, vec![f32::from(index), f32::from(index % 5), 1.0]))
            .collect::<Vec<_>>();
        // No queued chain leaves an entity in two tenants; entity 19 is put
        // in both directly. Entity 20 keeps tenant 7 from being reclaimed,
        // and the fillers give tenant 8 links a full replacement would change.
        for entities in [
            vec![(19, &stale), (20, &neighbor)],
            std::iter::once((19, &moved))
                .chain((100..).zip(&fillers))
                .collect(),
        ] {
            let insert = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
            maintain_entities(
                &db,
                &insert,
                &target,
                &cache_writes,
                &entities
                    .iter()
                    .map(|(entity_id, after)| {
                        VectorEntityMutation::new(IndexElementKind::Node, *entity_id, &[], after)
                    })
                    .collect::<Vec<_>>(),
            )
            .await
            .unwrap();
            insert.commit().await.unwrap();
        }
        let (stale_physical, stale_index) =
            tenant_index(&db, &target, &target.handle, &stale).await;
        let (moved_physical, moved_index) =
            tenant_index(&db, &target, &target.handle, &moved).await;
        assert!(stale_index.get_item(&db, 19).await.unwrap().is_some());
        let destination = physical_rows(&db, moved_physical).await;

        let update = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &update,
            &target,
            &cache_writes,
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                19,
                &stale,
                &moved,
            )],
        )
        .await
        .unwrap();
        update.commit().await.unwrap();

        assert!(stale_index.get_item(&db, 19).await.unwrap().is_none());
        assert!(stale_index.get_item(&db, 20).await.unwrap().is_some());
        assert_ne!(stale_physical, moved_physical);
        assert!(moved_index.get_item(&db, 19).await.unwrap().is_some());
        assert_eq!(physical_rows(&db, moved_physical).await, destination);
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn tenant_partition_reclaims_only_after_last_delete_and_reinsert_uses_fresh_id() {
        let db = test_db("vector-active-tenant-last-delete").await;
        let definition = validated_definition(Some("account_id"), VectorDistanceMetric::Euclidean);
        let target = active_target(definition, VectorPhysicalLayout::Partitioned);
        let properties = vec![
            property("$label", PropertyValue::String("Document".to_string())),
            property("account_id", PropertyValue::I64(7)),
            property("embedding", PropertyValue::F32Array(vec![1.0, 2.0, 3.0])),
        ];
        let document = vector_document(&target.definition, &properties)
            .unwrap()
            .unwrap();
        let partition =
            VectorTenantPartition::try_from_partition(document.partition().clone()).unwrap();

        let insert = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let insert_cache_writes = VectorCacheWriteSet::default();
        maintain_entities(
            &db,
            &insert,
            &target,
            &insert_cache_writes,
            &[41, 42].map(|entity_id| {
                VectorEntityMutation::new(IndexElementKind::Node, entity_id, &[], &properties)
            }),
        )
        .await
        .unwrap();
        insert.commit().await.unwrap();
        let first_physical = repository::load_vector_partition_mapping(
            &db,
            DataScope::LegacyUnscoped,
            target.index_id,
            target.generation,
            VectorPhysicalLayout::Partitioned,
            &partition,
        )
        .await
        .unwrap()
        .unwrap();
        let first_generation = vector::ValidatedVectorGenerationHandle::try_from_active::<
            vector::distance::Euclidean,
        >(&target.handle, first_physical)
        .unwrap();
        let first_index = VectorIndex::<vector::distance::Euclidean>::from_generation(
            &first_generation,
            Arc::default(),
        );

        let delete_non_last = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &delete_non_last,
            &target,
            &VectorCacheWriteSet::default(),
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                41,
                &properties,
                &[],
            )],
        )
        .await
        .unwrap();
        delete_non_last.commit().await.unwrap();
        assert_eq!(
            first_index.get_metadata(&db).await.unwrap().unwrap().count,
            1
        );
        assert_eq!(
            repository::load_vector_partition_mapping(
                &db,
                DataScope::LegacyUnscoped,
                target.index_id,
                target.generation,
                VectorPhysicalLayout::Partitioned,
                &partition,
            )
            .await
            .unwrap(),
            Some(first_physical)
        );
        let retained_snapshot = db.snapshot().unwrap();

        let delete_last = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &delete_last,
            &target,
            &VectorCacheWriteSet::default(),
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                42,
                &properties,
                &[],
            )],
        )
        .await
        .unwrap();
        delete_last.commit().await.unwrap();
        assert!(repository::load_vector_partition_mapping(
            &db,
            DataScope::LegacyUnscoped,
            target.index_id,
            target.generation,
            VectorPhysicalLayout::Partitioned,
            &partition,
        )
        .await
        .unwrap()
        .is_none());
        assert!(first_index.get_metadata(&db).await.unwrap().is_none());
        assert!(first_index
            .get_item(retained_snapshot.as_ref(), 42)
            .await
            .unwrap()
            .is_some());
        for lane in VectorStorageLane::ALL {
            let prefix = DataKey::data_prefix(
                DataScope::LegacyUnscoped,
                lane.prefix_key(first_physical.get()).to_bytes(),
            );
            let mut rows = db.scan_prefix(prefix, ..).await.unwrap();
            assert!(rows.next().await.unwrap().is_none(), "residue in {lane:?}");
        }

        let reinsert = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &reinsert,
            &target,
            &VectorCacheWriteSet::default(),
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                43,
                &[],
                &properties,
            )],
        )
        .await
        .unwrap();
        reinsert.commit().await.unwrap();
        let second_physical = repository::load_vector_partition_mapping(
            &db,
            DataScope::LegacyUnscoped,
            target.index_id,
            target.generation,
            VectorPhysicalLayout::Partitioned,
            &partition,
        )
        .await
        .unwrap()
        .unwrap();
        assert_ne!(first_physical, second_physical);
        let second_generation = vector::ValidatedVectorGenerationHandle::try_from_active::<
            vector::distance::Euclidean,
        >(&target.handle, second_physical)
        .unwrap();
        let second_index = VectorIndex::<vector::distance::Euclidean>::from_generation(
            &second_generation,
            Arc::default(),
        );
        assert!(second_index.get_item(&db, 43).await.unwrap().is_some());
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn tenant_partition_reclamation_fails_closed_on_physical_residue() {
        let db = test_db("vector-active-tenant-reclamation-residue").await;
        let definition = validated_definition(Some("account_id"), VectorDistanceMetric::Euclidean);
        let target = active_target(definition, VectorPhysicalLayout::Partitioned);
        let properties = vec![
            property("$label", PropertyValue::String("Document".to_string())),
            property("account_id", PropertyValue::I64(7)),
            property("embedding", PropertyValue::F32Array(vec![1.0, 2.0, 3.0])),
        ];
        let document = vector_document(&target.definition, &properties)
            .unwrap()
            .unwrap();
        let partition =
            VectorTenantPartition::try_from_partition(document.partition().clone()).unwrap();
        let insert = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &insert,
            &target,
            &VectorCacheWriteSet::default(),
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                51,
                &[],
                &properties,
            )],
        )
        .await
        .unwrap();
        insert.commit().await.unwrap();
        let physical = repository::load_vector_partition_mapping(
            &db,
            DataScope::LegacyUnscoped,
            target.index_id,
            target.generation,
            VectorPhysicalLayout::Partitioned,
            &partition,
        )
        .await
        .unwrap()
        .unwrap();
        let generation = vector::ValidatedVectorGenerationHandle::try_from_active::<
            vector::distance::Euclidean,
        >(&target.handle, physical)
        .unwrap();
        let index = VectorIndex::<vector::distance::Euclidean>::from_generation(
            &generation,
            Arc::default(),
        );
        let residue_key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::Vector(VectorKey::SimHash(
                crate::encoding::v2::keys::indexes::vector::VectorSimHashKey::new(
                    physical.get(),
                    999,
                ),
            )),
        }
        .to_bytes();
        db.put(
            residue_key,
            crate::encoding::v2::values::indexes::vector::simhash::encode_simhash(17),
        )
        .await
        .unwrap();

        let delete = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let error = maintain_entities(
            &db,
            &delete,
            &target,
            &VectorCacheWriteSet::default(),
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                51,
                &properties,
                &[],
            )],
        )
        .await
        .unwrap_err();
        assert!(matches!(error, HelixDbError::InvariantViolation(_)));
        drop(delete);
        assert_eq!(
            repository::load_vector_partition_mapping(
                &db,
                DataScope::LegacyUnscoped,
                target.index_id,
                target.generation,
                VectorPhysicalLayout::Partitioned,
                &partition,
            )
            .await
            .unwrap(),
            Some(physical)
        );
        assert!(index.get_item(&db, 51).await.unwrap().is_some());
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn last_delete_racing_insert_conflicts_then_retries_on_fresh_partition() {
        let db = test_db("vector-active-tenant-reclamation-race").await;
        let definition = validated_definition(Some("account_id"), VectorDistanceMetric::Euclidean);
        let target = active_target(definition, VectorPhysicalLayout::Partitioned);
        let properties = vec![
            property("$label", PropertyValue::String("Document".to_string())),
            property("account_id", PropertyValue::I64(7)),
            property("embedding", PropertyValue::F32Array(vec![1.0, 2.0, 3.0])),
        ];
        let document = vector_document(&target.definition, &properties)
            .unwrap()
            .unwrap();
        let partition =
            VectorTenantPartition::try_from_partition(document.partition().clone()).unwrap();
        let seed = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &seed,
            &target,
            &VectorCacheWriteSet::default(),
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                61,
                &[],
                &properties,
            )],
        )
        .await
        .unwrap();
        seed.commit().await.unwrap();
        let old_physical = repository::load_vector_partition_mapping(
            &db,
            DataScope::LegacyUnscoped,
            target.index_id,
            target.generation,
            VectorPhysicalLayout::Partitioned,
            &partition,
        )
        .await
        .unwrap()
        .unwrap();

        let delete = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &delete,
            &target,
            &VectorCacheWriteSet::default(),
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                61,
                &properties,
                &[],
            )],
        )
        .await
        .unwrap();
        let racing_insert = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &racing_insert,
            &target,
            &VectorCacheWriteSet::default(),
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                62,
                &[],
                &properties,
            )],
        )
        .await
        .unwrap();

        delete.commit().await.unwrap();
        let conflict = racing_insert.commit().await.unwrap_err();
        assert_eq!(conflict.kind(), slatedb::ErrorKind::Transaction);

        let retry = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        maintain_entities(
            &db,
            &retry,
            &target,
            &VectorCacheWriteSet::default(),
            &[VectorEntityMutation::new(
                IndexElementKind::Node,
                62,
                &[],
                &properties,
            )],
        )
        .await
        .unwrap();
        retry.commit().await.unwrap();
        let fresh_physical = repository::load_vector_partition_mapping(
            &db,
            DataScope::LegacyUnscoped,
            target.index_id,
            target.generation,
            VectorPhysicalLayout::Partitioned,
            &partition,
        )
        .await
        .unwrap()
        .unwrap();
        assert_ne!(old_physical, fresh_physical);
        let generation = vector::ValidatedVectorGenerationHandle::try_from_active::<
            vector::distance::Euclidean,
        >(&target.handle, fresh_physical)
        .unwrap();
        let index = VectorIndex::<vector::distance::Euclidean>::from_generation(
            &generation,
            Arc::default(),
        );
        assert!(index.get_item(&db, 62).await.unwrap().is_some());
        db.close().await.unwrap();
    }
}
