//! Production contracts for descriptor-bound vector cache hydration.
//!
//! The contracts exercise the real Active-generation loader using current V1
//! vector and Index V2 mapping rows and change no persisted representation.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use futures::stream::BoxStream;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::path::Path;
use slatedb::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as ObjectStoreResult,
};
use slatedb::{Db, IsolationLevel};

use super::*;
use crate::config::{SecondaryIndexDefinition, VectorIndexDefinition};
use crate::encoding::v2::keys::indexes::vector::{
    VectorEntryCandidateNodeKey, VectorItemKey, VectorKey, VectorLayer0NeighborsKey,
    VectorMemoryPrefixKey, VectorReverseEdgeKey, VectorSimHashDirectoryKey, VectorSimHashKey,
    VectorUpperVectorKey,
};
use crate::encoding::v2::keys::scope::{DataScope, TenantId};
use crate::encoding::v2::keys::{
    DataKey as GraphKey, DataKeyKind, ManagedIndexKey as IndexKey, ScopedKey, SecondaryEntryLane,
    VectorPartitionMappingKey,
};
use crate::encoding::v2::values::{encode_partition_mapping, encode_secondary_entry};
use crate::index_lifecycle::vector::hydrate_active_generations;
use crate::index_lifecycle::work::{
    SecondaryEntryValue, VectorPartitionMappingValue, VectorTenantPartition,
};
use crate::index_lifecycle::{
    ActiveIndexHandle, IndexEntityId, IndexGenerationId, IndexId, IndexOperationId, IndexRecordV2,
    IndexRevision, IndexStateTransition, PhysicalGeneration, ValidatedDynamicIndexDefinition,
    ValidatedVectorIndexDefinition, VectorGenerationDescriptor, VectorPhysicalIndexId,
    VectorPhysicalLayout,
};
use crate::search::vector::storage::PartWarm;
use crate::search::vector::test_support;
use crate::search::vector::VectorDistanceMetric;

#[derive(Debug, Default)]
struct CountingObjectStore {
    inner: InMemory,
    gets: AtomicU64,
    bytes: AtomicU64,
}

impl CountingObjectStore {
    fn reset(&self) {
        self.gets.store(0, Ordering::Relaxed);
        self.bytes.store(0, Ordering::Relaxed);
    }

    fn snapshot(&self) -> (u64, u64) {
        (
            self.gets.load(Ordering::Relaxed),
            self.bytes.load(Ordering::Relaxed),
        )
    }
}

impl fmt::Display for CountingObjectStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("counting-memory")
    }
}

#[async_trait::async_trait]
impl ObjectStore for CountingObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> ObjectStoreResult<PutResult> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> ObjectStoreResult<GetResult> {
        if location.as_ref().contains("/compacted/") {
            self.gets.fetch_add(1, Ordering::Relaxed);
        }
        let result = self.inner.get_opts(location, options).await?;
        self.bytes.fetch_add(
            result.range.end.saturating_sub(result.range.start),
            Ordering::Relaxed,
        );
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjectStoreResult<Path>>,
    ) -> BoxStream<'static, ObjectStoreResult<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> ObjectStoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> ObjectStoreResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Constructs matching Active and physical handles without bypassing V2 validation.
fn active_vector(
    scope: DataScope,
    index_id: u64,
    physical_index_id: u64,
    partitioned: bool,
) -> (ActiveIndexHandle, ValidatedVectorGenerationHandle) {
    active_vector_described(
        scope,
        index_id,
        physical_index_id,
        partitioned,
        VectorGenerationDescriptor::for_definition,
    )
}

/// [`active_vector`] with the generation descriptor `describe` derives.
fn active_vector_described(
    scope: DataScope,
    index_id: u64,
    physical_index_id: u64,
    partitioned: bool,
    describe: fn(&ValidatedVectorIndexDefinition) -> VectorGenerationDescriptor,
) -> (ActiveIndexHandle, ValidatedVectorGenerationHandle) {
    let mut definition = VectorIndexDefinition::new_node(
        "Document",
        "embedding",
        3,
        VectorDistanceMetric::Euclidean,
    )
    .expect("vector hydration definition validates");
    if partitioned {
        definition = definition
            .with_tenant_property("tenant")
            .expect("partitioned hydration definition validates");
    }
    let definition = ValidatedDynamicIndexDefinition::try_from(definition)
        .expect("hydration definition converts to V2");
    let ValidatedDynamicIndexDefinition::Vector(vector) = &definition else {
        panic!("hydration fixture constructs a vector definition");
    };
    let physical_index_id =
        VectorPhysicalIndexId::new(physical_index_id).expect("hydration physical ID is non-zero");
    let layout = if partitioned {
        VectorPhysicalLayout::Partitioned
    } else {
        VectorPhysicalLayout::Unpartitioned { physical_index_id }
    };
    let descriptor = describe(vector);
    let record = IndexRecordV2::building(
        IndexId::new(index_id).expect("hydration index ID is non-zero"),
        definition,
        IndexRevision::initial(),
        PhysicalGeneration::Vector {
            generation: IndexGenerationId::initial(),
            layout,
            descriptor,
        },
        IndexOperationId::new_v4(),
    )
    .expect("hydration building record validates")
    .transition(IndexStateTransition::Activate)
    .expect("hydration record activates");
    let active = ActiveIndexHandle::try_from_record(scope, &record)
        .expect("hydration Active handle validates");
    let physical =
        ValidatedVectorGenerationHandle::try_from_active_current(&active, physical_index_id)
            .expect("hydration physical handle matches Active descriptor");
    (active, physical)
}

/// Constructs a non-vector Active handle to prove hydration ignores other families.
fn active_secondary(scope: DataScope) -> ActiveIndexHandle {
    let definition = SecondaryIndexDefinition::node_equality("User", "email")
        .expect("secondary hydration definition validates")
        .try_into()
        .expect("secondary hydration definition converts to V2");
    let record = IndexRecordV2::building(
        IndexId::new(900).expect("secondary hydration ID is non-zero"),
        definition,
        IndexRevision::initial(),
        PhysicalGeneration::Secondary {
            generation: IndexGenerationId::initial(),
        },
        IndexOperationId::new_v4(),
    )
    .expect("secondary hydration record validates")
    .transition(IndexStateTransition::Activate)
    .expect("secondary hydration record activates");
    ActiveIndexHandle::try_from_record(scope, &record).expect("secondary Active handle validates")
}

/// Replaces the canonical descriptor with another valid metric descriptor.
///
/// Catalog loading normally makes this state impossible. Hydration still
/// rejects it because its input is a retained runtime capability and must fail
/// closed if that capability is corrupted in memory.
fn with_mismatched_descriptor(mut active: ActiveIndexHandle) -> ActiveIndexHandle {
    let definition =
        VectorIndexDefinition::new_node("Document", "embedding", 3, VectorDistanceMetric::Cosine)
            .expect("mismatched descriptor definition validates");
    let definition = ValidatedDynamicIndexDefinition::try_from(definition)
        .expect("mismatched descriptor definition converts to V2");
    let ValidatedDynamicIndexDefinition::Vector(definition) = definition else {
        panic!("mismatched descriptor fixture constructs a vector definition")
    };
    let ActiveIndexHandle::Vector { descriptor, .. } = &mut active else {
        panic!("mismatched descriptor fixture receives a vector handle")
    };
    *descriptor = VectorGenerationDescriptor::for_definition(&definition);
    active
}

/// Builds one deployed upper-vector row key.
fn upper_vector_key(scope: DataScope, physical_index_id: u64, node_id: u64) -> Bytes {
    GraphKey::Data {
        scope,
        kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
            physical_index_id,
            node_id,
        ))),
    }
    .to_bytes()
}

/// Persists one exact partition mapping through the current work-value codec.
async fn put_partition_mapping(
    db: &Db,
    scope: DataScope,
    index_id: IndexId,
    key_partition: &VectorTenantPartition,
    value_partition: VectorTenantPartition,
    physical_index_id: VectorPhysicalIndexId,
) {
    let key = IndexKey::Data {
        scope,
        kind: ScopedKey::VectorPartitionMapping(VectorPartitionMappingKey {
            index_id,
            generation: IndexGenerationId::initial(),
            partition: key_partition.fingerprint(),
        }),
    }
    .to_bytes();
    let value = encode_partition_mapping(&VectorPartitionMappingValue {
        index_id,
        generation: IndexGenerationId::initial(),
        partition: value_partition,
        physical_index_id,
    });
    let transaction = db
        .begin(IsolationLevel::Snapshot)
        .expect("partition mapping transaction opens");
    transaction
        .put(key, value)
        .expect("partition mapping stages");
    transaction
        .commit()
        .await
        .expect("partition mapping commits");
}

/// Covers empty inventories, family filtering, and zero-entry publication rules.
#[tokio::test]
async fn empty_contracts() {
    assert_eq!(
        VectorCacheHydrationBudget::from_optional_bytes(Some(7)).bytes(),
        Some(7)
    );
    assert_eq!(
        VectorCacheHydrationBudget::from_optional_bytes(None).bytes(),
        None
    );
    let scope = DataScope::LegacyUnscoped;
    let db = test_support::memory_db("production-vector-hydration-empty").await;
    let registry = VectorCacheRegistry::default();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active_secondary(DataScope::LegacyUnscoped)],
        &registry,
        VectorCacheHydrationBudget::Bounded(1),
        None,
    )
    .await
    .expect("non-vector Active handles are ignored");

    let (mismatched, _) = active_vector(DataScope::LegacyUnscoped, 16, 161, false);
    assert!(matches!(
        hydrate_active_generations(
            VectorCacheSnapshotSource::Writer(&db),
            scope,
            vec![with_mismatched_descriptor(mismatched)],
            &registry,
            VectorCacheHydrationBudget::Unbounded,
            None,
        )
        .await,
        Err(HelixDbError::IndexCatalogCorruption(_))
    ));

    let (active, physical) = active_vector(DataScope::LegacyUnscoped, 1, 11, false);
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active.clone()],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .expect("empty unbounded hydration completes");
    assert_eq!(
        registry
            .resident_guard_for(&physical)
            .unwrap()
            .store()
            .estimated_bytes(),
        0
    );
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Bounded(0),
        None,
    )
    .await
    .expect("zero-budget hydration publishes an empty store");
    assert_eq!(
        registry
            .resident_guard_for(&physical)
            .unwrap()
            .store()
            .estimated_bytes(),
        0
    );

    let (reserved_active, reserved_physical) =
        active_vector(DataScope::LegacyUnscoped, 12, 121, false);
    let reservation =
        registry.prepare_hydration(&reserved_physical, VectorMemoryAdmissionBudget::Unbounded);
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![reserved_active],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .expect("an independently reserved generation is skipped");
    drop(reservation);
    db.close().await.expect("empty hydration database closes");
}

/// Covers initial publication, immutable refresh, and deterministic budget shares.
#[tokio::test]
async fn refresh_and_budget_contracts() {
    let db = test_support::memory_db("production-vector-hydration-refresh").await;
    let scope = DataScope::LegacyUnscoped;
    let (active, physical) = active_vector(scope, 2, 21, false);
    let first_key = upper_vector_key(scope, 21, 1);
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(&first_key, Bytes::from_static(b"first"))
        .unwrap();
    transaction.commit().await.unwrap();
    let registry = VectorCacheRegistry::default();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active.clone()],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .expect("initial hydration publishes");
    let first = registry
        .resident_guard_for(&physical)
        .expect("initial store has a read guard");

    let second_key = upper_vector_key(scope, 21, 2);
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(second_key, Bytes::from_static(b"second"))
        .unwrap();
    transaction.commit().await.unwrap();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active.clone()],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .expect("refresh hydration publishes");
    let refreshed = registry
        .resident_guard_for(&physical)
        .expect("refreshed store has a read guard");
    assert!(refreshed.store().get_upper_vector(2).is_some());
    assert!(first.store().get_upper_vector(2).is_none());
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Bounded(0),
        None,
    )
    .await
    .expect("zero-budget refresh publishes an exact empty snapshot");
    assert_eq!(
        registry
            .resident_guard_for(&physical)
            .expect("empty refresh remains a valid store")
            .store()
            .estimated_bytes(),
        0
    );

    let (low_active, low) = active_vector(scope, 3, 31, false);
    let (high_active, high) = active_vector(scope, 4, 41, false);
    let value = Bytes::from_static(b"equal-size");
    let low_key = upper_vector_key(scope, 31, 1);
    let high_key = upper_vector_key(scope, 41, 1);
    assert_eq!(low_key.len(), high_key.len());
    let row_bytes = super::super::store::isolated_upper_row_admission_bytes(
        u64::try_from(value.len()).expect("hydration row length fits u64"),
    );
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction.put(low_key, value.clone()).unwrap();
    transaction.put(high_key, value).unwrap();
    transaction.commit().await.unwrap();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![high_active.clone(), low_active.clone()],
        &registry,
        VectorCacheHydrationBudget::Bounded(row_bytes * 2 - 1),
        None,
    )
    .await
    .expect("sorted deterministic budget hydration completes");
    assert_eq!(
        registry
            .resident_guard_for(&low)
            .expect("lower sorted target receives remainder")
            .store()
            .estimated_bytes(),
        row_bytes
    );
    assert_eq!(
        registry
            .resident_guard_for(&high)
            .unwrap()
            .store()
            .estimated_bytes(),
        0
    );
    let low_before = registry.resident_guard_for(&low).unwrap();
    let high_before = registry.resident_guard_for(&high).unwrap();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![high_active.clone(), low_active.clone()],
        &registry,
        VectorCacheHydrationBudget::Bounded(row_bytes * 2 - 1),
        None,
    )
    .await
    .unwrap();
    assert!(Arc::ptr_eq(
        low_before.store(),
        registry.resident_guard_for(&low).unwrap().store()
    ));
    assert!(Arc::ptr_eq(
        high_before.store(),
        registry.resident_guard_for(&high).unwrap().store()
    ));
    // Inventory changes redistribute admission even without a storage commit.
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![high_active.clone()],
        &registry,
        VectorCacheHydrationBudget::Bounded(row_bytes * 2 - 1),
        None,
    )
    .await
    .unwrap();
    let high_grown = registry.resident_guard_for(&high).unwrap();
    assert!(!Arc::ptr_eq(high_before.store(), high_grown.store()));
    assert!(high_grown.store().get_upper_vector(1).is_some());
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![low_active, high_active],
        &registry,
        VectorCacheHydrationBudget::Bounded(row_bytes * 2 - 1),
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        registry
            .resident_guard_for(&high)
            .unwrap()
            .store()
            .estimated_bytes(),
        0
    );
    db.close().await.expect("refresh hydration database closes");
}

/// Covers partition mapping validation, scope identity, and duplicate ownership.
#[tokio::test]
async fn partition_contracts() {
    let scope = DataScope::LegacyUnscoped;
    let db = test_support::memory_db("production-vector-hydration-partition").await;
    let index_id = IndexId::new(5).unwrap();
    let physical_id = VectorPhysicalIndexId::new(51).unwrap();
    let (active, physical) = active_vector(scope, index_id.get(), physical_id.get(), true);
    let partition = VectorTenantPartition::try_new(Bytes::from_static(b"tenant-a")).unwrap();
    put_partition_mapping(
        &db,
        scope,
        index_id,
        &partition,
        partition.clone(),
        physical_id,
    )
    .await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(
            upper_vector_key(scope, physical_id.get(), 3),
            Bytes::from_static(b"partitioned"),
        )
        .unwrap();
    transaction.commit().await.unwrap();
    let registry = VectorCacheRegistry::default();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active.clone()],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .expect("valid partition mapping hydrates");
    assert!(registry.resident_guard_for(&physical).is_ok());
    let before = registry.resident_guard_for(&physical).unwrap();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active.clone()],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    assert!(Arc::ptr_eq(
        before.store(),
        registry.resident_guard_for(&physical).unwrap().store()
    ));
    let added_partition = VectorTenantPartition::try_new(Bytes::from_static(b"tenant-b")).unwrap();
    let added_id = VectorPhysicalIndexId::new(52).unwrap();
    put_partition_mapping(
        &db,
        scope,
        index_id,
        &added_partition,
        added_partition.clone(),
        added_id,
    )
    .await;
    let added =
        ValidatedVectorGenerationHandle::try_from_active_current(&active, added_id).unwrap();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    assert!(registry.resident_guard_for(&added).is_ok());
    assert!(!Arc::ptr_eq(
        before.store(),
        registry.resident_guard_for(&physical).unwrap().store()
    ));
    db.close()
        .await
        .expect("partition hydration database closes");

    let db =
        test_support::memory_db("production-vector-hydration-partition-descriptor-mismatch").await;
    let index_id = IndexId::new(17).unwrap();
    let physical_id = VectorPhysicalIndexId::new(171).unwrap();
    let (active, _) = active_vector(scope, index_id.get(), physical_id.get(), true);
    let partition = VectorTenantPartition::try_new(Bytes::from_static(b"descriptor")).unwrap();
    put_partition_mapping(
        &db,
        scope,
        index_id,
        &partition,
        partition.clone(),
        physical_id,
    )
    .await;
    assert!(matches!(
        hydrate_active_generations(
            VectorCacheSnapshotSource::Writer(&db),
            scope,
            vec![with_mismatched_descriptor(active)],
            &registry,
            VectorCacheHydrationBudget::Unbounded,
            None,
        )
        .await,
        Err(HelixDbError::IndexCatalogCorruption(_))
    ));
    db.close()
        .await
        .expect("partition descriptor-mismatch database closes");

    let db = test_support::memory_db("production-vector-hydration-partition-mismatch").await;
    let index_id = IndexId::new(6).unwrap();
    let physical_id = VectorPhysicalIndexId::new(61).unwrap();
    let (active, physical) = active_vector(scope, index_id.get(), physical_id.get(), true);
    let key_partition = VectorTenantPartition::try_new(Bytes::from_static(b"tenant-key")).unwrap();
    let value_partition =
        VectorTenantPartition::try_new(Bytes::from_static(b"tenant-value")).unwrap();
    put_partition_mapping(
        &db,
        scope,
        index_id,
        &key_partition,
        value_partition,
        physical_id,
    )
    .await;
    assert!(hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .is_err());
    assert!(registry.resident_guard_for(&physical).is_err());
    db.close()
        .await
        .expect("mismatch hydration database closes");

    let db = test_support::memory_db("production-vector-hydration-wrong-value-kind").await;
    let index_id = IndexId::new(13).unwrap();
    let physical_id = VectorPhysicalIndexId::new(131).unwrap();
    let (active, _) = active_vector(scope, index_id.get(), physical_id.get(), true);
    let partition = VectorTenantPartition::try_new(Bytes::from_static(b"wrong-kind")).unwrap();
    let key = IndexKey::Data {
        scope,
        kind: ScopedKey::VectorPartitionMapping(VectorPartitionMappingKey {
            index_id,
            generation: IndexGenerationId::initial(),
            partition: partition.fingerprint(),
        }),
    }
    .to_bytes();
    let value = encode_secondary_entry(&SecondaryEntryValue {
        index_id,
        generation: IndexGenerationId::initial(),
        lane: SecondaryEntryLane::NodeEquality,
        entity_id: IndexEntityId::initial(),
    });
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction.put(key, value).unwrap();
    transaction.commit().await.unwrap();
    assert!(hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .is_err());
    db.close()
        .await
        .expect("wrong-kind hydration database closes");

    let db = test_support::memory_db("production-vector-hydration-partition-duplicate").await;
    let index_id = IndexId::new(14).unwrap();
    let physical_id = VectorPhysicalIndexId::new(141).unwrap();
    let (active, _) = active_vector(scope, index_id.get(), physical_id.get(), true);
    let first_partition = VectorTenantPartition::try_new(Bytes::from_static(b"first")).unwrap();
    let second_partition = VectorTenantPartition::try_new(Bytes::from_static(b"second")).unwrap();
    put_partition_mapping(
        &db,
        scope,
        index_id,
        &first_partition,
        first_partition.clone(),
        physical_id,
    )
    .await;
    put_partition_mapping(
        &db,
        scope,
        index_id,
        &second_partition,
        second_partition.clone(),
        physical_id,
    )
    .await;
    assert!(hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .is_err());
    db.close()
        .await
        .expect("duplicate partition database closes");

    let db = test_support::memory_db("production-vector-hydration-duplicate").await;
    let (first_active, first) = active_vector(scope, 7, 71, false);
    let (second_active, second) = active_vector(scope, 8, 71, false);
    let duplicate_registry = VectorCacheRegistry::default();
    assert!(hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![first_active, second_active],
        &duplicate_registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .is_err());
    assert!(duplicate_registry.resident_guard_for(&first).is_err());
    assert!(duplicate_registry.resident_guard_for(&second).is_err());

    let first_scope = DataScope::Tenant(TenantId::from_u128(1));
    let second_scope = DataScope::Tenant(TenantId::from_u128(2));
    let (first_active, first) = active_vector(first_scope, 9, 81, false);
    let (second_active, second) = active_vector(second_scope, 9, 81, false);
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(
            upper_vector_key(first_scope, 81, 1),
            Bytes::from_static(b"first-scope"),
        )
        .unwrap();
    transaction
        .put(
            upper_vector_key(second_scope, 81, 1),
            Bytes::from_static(b"second-scope"),
        )
        .unwrap();
    transaction.commit().await.unwrap();
    for (scope, active) in [(second_scope, second_active), (first_scope, first_active)] {
        hydrate_active_generations(
            VectorCacheSnapshotSource::Writer(&db),
            scope,
            vec![active],
            &duplicate_registry,
            VectorCacheHydrationBudget::Unbounded,
            None,
        )
        .await
        .expect("same physical ID in distinct scopes hydrates");
    }
    assert!(matches!(
        hydrate_active_generations(
            VectorCacheSnapshotSource::Writer(&db),
            first_scope,
            vec![active_vector(second_scope, 10, 82, false).0],
            &duplicate_registry,
            VectorCacheHydrationBudget::Unbounded,
            None,
        )
        .await,
        Err(HelixDbError::InvariantViolation(_))
    ));
    assert!(duplicate_registry.resident_guard_for(&first).is_ok());
    assert!(duplicate_registry.resident_guard_for(&second).is_ok());
    db.close()
        .await
        .expect("duplicate hydration database closes");
}

/// Covers cancellation and malformed physical-row failure without publication.
#[tokio::test]
async fn shutdown_and_corruption_contracts() {
    let scope = DataScope::LegacyUnscoped;
    let db = test_support::memory_db("production-vector-hydration-shutdown").await;
    let (active, physical) = active_vector(scope, 10, 101, false);
    let registry = VectorCacheRegistry::default();
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(true);
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        Some(&mut shutdown_rx),
    )
    .await
    .expect("pre-signalled shutdown cancels hydration");
    assert!(registry.resident_guard_for(&physical).is_err());
    db.close()
        .await
        .expect("shutdown hydration database closes");

    let db = test_support::memory_db("production-vector-hydration-closed-shutdown").await;
    let (active, physical) = active_vector(scope, 15, 151, false);
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(
            upper_vector_key(scope, 151, 1),
            Bytes::from_static(b"cancelled"),
        )
        .unwrap();
    transaction.commit().await.unwrap();
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    drop(shutdown_tx);
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        Some(&mut shutdown_rx),
    )
    .await
    .expect("closed shutdown channel cancels an active load");
    assert!(registry.resident_guard_for(&physical).is_err());
    db.close()
        .await
        .expect("closed-shutdown hydration database closes");

    let db = test_support::memory_db("production-vector-hydration-corrupt").await;
    let (active, physical) = active_vector(scope, 11, 111, false);
    let mut malformed = GraphKey::Data {
        scope,
        kind: DataKeyKind::Vector(VectorKey::MemoryPrefix(VectorMemoryPrefixKey::new(111))),
    }
    .to_bytes()
    .to_vec();
    malformed.push(0xFE);
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(malformed, Bytes::from_static(b"malformed"))
        .unwrap();
    transaction.commit().await.unwrap();
    assert!(hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .is_err());
    assert!(registry.resident_guard_for(&physical).is_err());
    db.close().await.expect("corrupt hydration database closes");
}

/// Exercises every production hydration ownership and admission boundary.
/// Repeated passes reuse the same resident store and never re-fetch its SSTs.
#[tokio::test]
async fn idle_refresh_contracts() {
    let object_store = Arc::new(CountingObjectStore::default());
    let settings = slatedb::config::Settings {
        compactor_options: None,
        ..Default::default()
    };
    let db = Db::builder("idle-vector-hydration", object_store.clone())
        .with_settings(settings)
        .build()
        .await
        .unwrap();
    let scope = DataScope::LegacyUnscoped;
    let (active, handle) = active_vector(scope, 21, 211, false);
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    for node in 1..=128 {
        transaction
            .put(
                upper_vector_key(scope, 211, node),
                Bytes::from(vec![7; 1024]),
            )
            .unwrap();
    }
    transaction.commit().await.unwrap();
    db.flush().await.unwrap();
    // Reopen to ensure hydration reads SSTs rather than the writer's memtable.
    db.close().await.unwrap();
    let settings = slatedb::config::Settings {
        compactor_options: None,
        ..Default::default()
    };
    let db = Db::builder("idle-vector-hydration", object_store.clone())
        .with_settings(settings)
        .build()
        .await
        .unwrap();
    let registry = VectorCacheRegistry::default();
    for budget in [
        VectorCacheHydrationBudget::Unbounded,
        VectorCacheHydrationBudget::Bounded(4096),
        VectorCacheHydrationBudget::Bounded(0),
        VectorCacheHydrationBudget::Unbounded,
    ] {
        object_store.reset();
        hydrate_active_generations(
            VectorCacheSnapshotSource::Writer(&db),
            scope,
            vec![active.clone()],
            &registry,
            budget,
            None,
        )
        .await
        .unwrap();
        let first = registry.resident_guard_for(&handle).unwrap();
        assert!(
            object_store.snapshot().0 > 0,
            "changed admission must load uncached SST data"
        );
        assert!(budget
            .bytes()
            .is_none_or(|limit| first.store().estimated_bytes() <= limit));
        let reads = object_store.snapshot().0;
        for _ in 0..3 {
            hydrate_active_generations(
                VectorCacheSnapshotSource::Writer(&db),
                scope,
                vec![active.clone()],
                &registry,
                budget,
                None,
            )
            .await
            .unwrap();
            let next = registry.resident_guard_for(&handle).unwrap();
            assert!(Arc::ptr_eq(first.store(), next.store()));
            assert_eq!(
                object_store.snapshot().0,
                reads,
                "idle refresh must not read vector SSTs"
            );
        }
    }
    let before = registry.resident_guard_for(&handle).unwrap();
    // An aborted transaction must not invalidate the snapshot.
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(
            upper_vector_key(scope, 211, 1),
            Bytes::from_static(b"aborted"),
        )
        .unwrap();
    drop(transaction);
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active.clone()],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    assert!(Arc::ptr_eq(
        before.store(),
        registry.resident_guard_for(&handle).unwrap().store()
    ));
    // An unrelated index write still changes exact snapshot eligibility.
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(
            upper_vector_key(scope, 999, 1),
            Bytes::from_static(b"unrelated"),
        )
        .unwrap();
    transaction.commit().await.unwrap();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active.clone()],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    let unrelated = registry.resident_guard_for(&handle).unwrap();
    assert!(!Arc::ptr_eq(before.store(), unrelated.store()));
    assert_eq!(
        unrelated.store().visible_seq(),
        db.snapshot().unwrap().seq()
    );
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(
            upper_vector_key(scope, 211, 1),
            Bytes::from_static(b"updated"),
        )
        .unwrap();
    transaction.commit().await.unwrap();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active.clone()],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    let updated = registry.resident_guard_for(&handle).unwrap();
    assert_eq!(
        updated.store().get_upper_vector(1).unwrap().as_ref(),
        b"updated"
    );
    assert_ne!(
        before.store().get_upper_vector(1).unwrap().as_ref(),
        b"updated"
    );
    // Empty indexes retain their successfully published empty snapshot too.
    let (empty_active, empty_handle) = active_vector(scope, 22, 221, false);
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![empty_active.clone()],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    let empty = registry.resident_guard_for(&empty_handle).unwrap();
    assert_eq!(empty.store().estimated_bytes(), 0);
    for _ in 0..3 {
        hydrate_active_generations(
            VectorCacheSnapshotSource::Writer(&db),
            scope,
            vec![empty_active.clone()],
            &registry,
            VectorCacheHydrationBudget::Unbounded,
            None,
        )
        .await
        .unwrap();
        assert!(Arc::ptr_eq(
            empty.store(),
            registry.resident_guard_for(&empty_handle).unwrap().store()
        ));
    }
    db.close().await.unwrap();
}

/// How the gated object store treats reads of compacted SSTs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SstReads {
    Open,
    Held,
}

/// In-memory object store that can hold reads of compacted SSTs, so a
/// reader load stays in flight while the reader replays newer WAL.
#[derive(Debug)]
struct GatedSstStore {
    inner: InMemory,
    reads: watch::Sender<SstReads>,
    /// Counts compacted SST reads that found the gate held.
    held_reads: watch::Sender<usize>,
}

impl std::fmt::Display for GatedSstStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("gated-sst-memory")
    }
}

#[async_trait::async_trait]
impl ObjectStore for GatedSstStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> ObjectStoreResult<PutResult> {
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> ObjectStoreResult<GetResult> {
        if location.as_ref().contains("/compacted/") {
            let mut reads = self.reads.subscribe();
            if *reads.borrow_and_update() == SstReads::Held {
                self.held_reads.send_modify(|held| *held += 1);
            }
            reads
                .wait_for(|reads| *reads == SstReads::Open)
                .await
                .expect("the gate outlives its store");
        }
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, ObjectStoreResult<Path>>,
    ) -> BoxStream<'static, ObjectStoreResult<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> ObjectStoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> ObjectStoreResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Proves a reader drops only the load it outruns: while one target's load
/// waits on a held compacted-SST read, the reader replays newer WAL, so that
/// load publishes nothing and the next target loads from a fresh snapshot.
#[tokio::test]
async fn reader_outrun_contracts() {
    let path = "vector-cache-reader-outrun";
    let gate = Arc::new(GatedSstStore {
        inner: InMemory::new(),
        reads: watch::Sender::new(SstReads::Open),
        held_reads: watch::Sender::new(0),
    });
    let object_store: Arc<dyn ObjectStore> = Arc::clone(&gate) as Arc<dyn ObjectStore>;
    let db = Db::builder(path, Arc::clone(&object_store))
        .build()
        .await
        .unwrap();
    let scope = DataScope::LegacyUnscoped;
    let (outrun, outrun_handle) = active_vector(scope, 7, 71, false);
    let (fresh, fresh_handle) = active_vector(scope, 8, 81, false);
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(
            upper_vector_key(scope, 71, 1),
            Bytes::from_static(b"outrun"),
        )
        .unwrap();
    transaction
        .put(upper_vector_key(scope, 81, 1), Bytes::from_static(b"fresh"))
        .unwrap();
    transaction.commit().await.unwrap();
    // Both rows live only in a compacted SST, so each load reads through the gate.
    db.flush_with_options(slatedb::config::FlushOptions {
        flush_type: slatedb::config::FlushType::MemTable,
    })
    .await
    .unwrap();
    let reader = slatedb::DbReader::open(
        path,
        object_store,
        slatedb::DbReaderMode::ManagedCheckpoint,
        slatedb::config::DbReaderOptions {
            manifest_poll_interval: std::time::Duration::from_millis(10),
            wal_poll_interval: std::time::Duration::from_millis(10),
            ..slatedb::config::DbReaderOptions::default()
        },
    )
    .await
    .unwrap();
    let hydrated_seq = reader.snapshot().await.unwrap().seq();
    let registry = VectorCacheRegistry::default();

    gate.reads.send_replace(SstReads::Held);
    let hydrate = hydrate_active_generations(
        VectorCacheSnapshotSource::Reader(&reader),
        scope,
        vec![fresh, outrun],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    );
    let advance = async {
        // The first target in canonical order is loading and waits on the gate.
        gate.held_reads
            .subscribe()
            .wait_for(|held| *held > 0)
            .await
            .unwrap();
        db.put(b"unrelated-graph-row", Bytes::from_static(b"row"))
            .await
            .unwrap();
        reader
            .subscribe()
            .wait_for(|status| status.durable_seq > hydrated_seq)
            .await
            .unwrap();
        gate.reads.send_replace(SstReads::Open);
    };
    let (outcome, ()) = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        tokio::join!(hydrate, advance)
    })
    .await
    .expect("the pass finishes once the gate opens");

    assert_eq!(outcome.unwrap(), VectorCacheHydrationOutcome::Outrun);
    assert!(
        matches!(
            registry.resident_guard_for(&outrun_handle),
            Err(
                crate::search::vector::cache::registry::VectorCacheReadGuardError::Unavailable(
                    crate::search::vector::cache::registry::VectorCacheLifecycle::Vacant
                )
            )
        ),
        "the outrun load publishes nothing and leaves its entry for the next pass"
    );
    let fresh_guard = registry.resident_guard_for(&fresh_handle).unwrap();
    assert!(
        fresh_guard.store().visible_seq() > hydrated_seq,
        "the next target loads from a fresh snapshot the reader has not moved past"
    );
    assert_eq!(
        fresh_guard.store().visible_seq(),
        reader.snapshot().await.unwrap().seq()
    );
    assert_eq!(
        fresh_guard.store().get_upper_vector(1).as_deref(),
        Some(b"fresh".as_slice())
    );
    drop(fresh_guard);
    reader.close().await.unwrap();
    db.close().await.unwrap();
}

/// Drives every exit and outcome of the reader refresh loop with scripted
/// passes, so no assertion depends on timing.
#[tokio::test]
async fn reader_refresh_contracts() {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    const INTERVAL: Duration = Duration::from_secs(3600);

    // Shutdown requested before the loop starts: no pass runs.
    let (_status_tx, status) = watch::channel(0_u64);
    let (_shutdown_tx, shutdown) = watch::channel(true);
    let (initial_tx, initial) = watch::channel(false);
    let passes = AtomicUsize::new(0);
    crate::search::vector::cache::reader_refresh::run_reader_refreshes(
        status,
        |sequence: &u64| *sequence,
        INTERVAL,
        shutdown,
        initial_tx,
        || {
            passes.fetch_add(1, Ordering::Relaxed);
            async { Some(VectorCacheHydrationOutcome::Settled) }
        },
    )
    .await;
    assert_eq!(passes.load(Ordering::Relaxed), 0);
    assert!(!*initial.borrow());

    // The first pass is outrun, so the next one is due at once. Meanwhile a
    // shutdown change that keeps `false` is ignored, and the closed status
    // channel never makes a pass due. The second pass finds the database gone.
    let (status_tx, status) = watch::channel(0_u64);
    let (shutdown_tx, shutdown) = watch::channel(false);
    let (initial_tx, initial) = watch::channel(false);
    let mut status_tx = Some(status_tx);
    let passes = AtomicUsize::new(0);
    crate::search::vector::cache::reader_refresh::run_reader_refreshes(
        status,
        |sequence: &u64| *sequence,
        INTERVAL,
        shutdown,
        initial_tx,
        || {
            let pass = passes.fetch_add(1, Ordering::Relaxed);
            if pass == 0 {
                shutdown_tx.send_replace(false);
                drop(status_tx.take());
            }
            async move { (pass == 0).then_some(VectorCacheHydrationOutcome::Outrun) }
        },
    )
    .await;
    assert_eq!(passes.load(Ordering::Relaxed), 2);
    assert!(*initial.borrow());
}

/// Reader that records the options of every scan and can fail one of them.
struct ScanRecorder<'a> {
    inner: &'a Db,
    /// The 1-based scan that fails, if any.
    failing_scan: Option<usize>,
    scans: std::sync::Mutex<Vec<(bool, usize, usize)>>,
}

impl<'a> ScanRecorder<'a> {
    fn new(inner: &'a Db, failing_scan: Option<usize>) -> Self {
        Self {
            inner,
            failing_scan,
            scans: std::sync::Mutex::new(Vec::new()),
        }
    }
}

#[async_trait::async_trait]
impl slatedb::DbReadOps for ScanRecorder<'_> {
    async fn get_with_options<K: AsRef<[u8]> + Send>(
        &self,
        key: K,
        options: &slatedb::config::ReadOptions,
    ) -> std::result::Result<Option<Bytes>, slatedb::Error> {
        self.inner.get_with_options(key, options).await
    }

    async fn multi_get_with_options<K>(
        &self,
        keys: &[K],
        options: &slatedb::config::ReadOptions,
    ) -> std::result::Result<Vec<Option<Bytes>>, slatedb::Error>
    where
        K: AsRef<[u8]> + Send + Sync,
    {
        self.inner.multi_get_with_options(keys, options).await
    }

    async fn get_key_value_with_options<K: AsRef<[u8]> + Send>(
        &self,
        key: K,
        options: &slatedb::config::ReadOptions,
    ) -> std::result::Result<Option<slatedb::KeyValue>, slatedb::Error> {
        self.inner.get_key_value_with_options(key, options).await
    }

    async fn scan_with_options<T>(
        &self,
        range: T,
        options: &slatedb::config::ScanOptions,
    ) -> std::result::Result<slatedb::DbIterator, slatedb::Error>
    where
        T: slatedb::ByteRangeBounds + Send,
    {
        let scan = {
            let mut scans = self.scans.lock().unwrap();
            scans.push((
                options.cache_blocks,
                options.read_ahead_bytes,
                options.max_fetch_tasks,
            ));
            scans.len()
        };
        match self.failing_scan == Some(scan) {
            true => Err(slatedb::Error::unavailable(format!(
                "injected failure on scan {scan}"
            ))),
            false => self.inner.scan_with_options(range, options).await,
        }
    }
}

/// Proves the object-store warm reads exactly one target's hot lane, payloads
/// and, for a directory generation, SimHash directory; charges each range's
/// bytes rounded up to whole parts; scans with part-sized read-ahead, one
/// fetch task and no block caching; stops at its budget across targets in
/// order; and charges and skips a target it cannot finish.
#[tokio::test]
async fn part_warm_contracts() {
    let scope = DataScope::LegacyUnscoped;
    let db = test_support::memory_db("vector-part-warm-contract").await;
    let (_, first) = active_vector(scope, 1, 11, false);
    let (_, second) = active_vector(scope, 2, 12, false);
    let (_, legacy) = active_vector_described(
        scope,
        4,
        11,
        false,
        VectorGenerationDescriptor::legacy_for_definition,
    );
    assert!(first.has_simhash_directory());
    assert!(!legacy.has_simhash_directory());
    let key = |scope: DataScope, key: VectorKey| {
        GraphKey::Data {
            scope,
            kind: DataKeyKind::Vector(key),
        }
        .to_bytes()
    };
    // Physical index 11's hot lane, payloads and directory rows.
    let hot = (1..=40u64)
        .flat_map(|node| {
            [
                (
                    key(
                        scope,
                        VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(11, node)),
                    ),
                    vec![7u8; 32],
                ),
                (
                    key(scope, VectorKey::SimHash(VectorSimHashKey::new(11, node))),
                    vec![5u8; 8],
                ),
            ]
        })
        .chain([(upper_vector_key(scope, 11, 1), vec![6u8; 12])])
        .collect::<Vec<_>>();
    let payloads = (1..=40u64)
        .map(|node| {
            (
                key(
                    scope,
                    VectorKey::Vector(VectorItemKey::new(11, node.rotate_left(17), node)),
                ),
                vec![9u8; 64],
            )
        })
        .collect::<Vec<_>>();
    let directory = (1..=5u64)
        .map(|node| {
            (
                key(
                    scope,
                    VectorKey::SimHashDirectory(VectorSimHashDirectoryKey::new(11, node, node)),
                ),
                vec![1u8; 8],
            )
        })
        .collect::<Vec<_>>();
    // Rows a warm of index 11 must not read: other row families, index 12
    // and another scope.
    let ignored = [
        key(
            scope,
            VectorKey::EntryCandidateNode(VectorEntryCandidateNodeKey::new(11, 1)),
        ),
        key(
            scope,
            VectorKey::ReverseEdge(VectorReverseEdgeKey::new(11, 1, 0, 2)),
        ),
        key(
            DataScope::Tenant(TenantId::from_u128(7)),
            VectorKey::Vector(VectorItemKey::new(11, 1, 1)),
        ),
    ];
    let second_rows = [key(scope, VectorKey::Vector(VectorItemKey::new(12, 1, 1)))];
    let mut batch = slatedb::WriteBatch::new();
    hot.iter()
        .chain(&payloads)
        .chain(&directory)
        .for_each(|(key, value)| batch.put(key, value));
    ignored
        .iter()
        .chain(&second_rows)
        .for_each(|key| batch.put(key, vec![3u8; 16]));
    db.write(batch).await.expect("warm fixture rows commit");

    let bytes = |rows: &[(Bytes, Vec<u8>)]| {
        rows.iter()
            .map(|(key, value)| (key.len() + value.len()) as u64)
            .sum::<u64>()
    };
    let (hot_bytes, payload_bytes) = (bytes(&hot), bytes(&payloads));
    let first_bytes = hot_bytes + payload_bytes + bytes(&directory);
    let second_bytes = (second_rows[0].len() + 16) as u64;
    // One-byte parts charge exact row bytes.
    let warm = |targets: Vec<ValidatedVectorGenerationHandle>, budget: u64| {
        let db = &db;
        async move { crate::search::vector::warm_object_store_parts(db, &targets, 1, budget).await }
    };

    let summary = warm(vec![first.clone()], u64::MAX).await;
    assert_eq!(summary.read, PartWarm::Complete(first_bytes));
    assert_eq!((summary.warmed_targets, summary.failed_targets), (1, 0));
    // A generation without a directory skips its directory rows.
    assert_eq!(
        warm(vec![legacy.clone()], u64::MAX).await.read,
        PartWarm::Complete(hot_bytes + payload_bytes)
    );

    // Each range is charged at least its whole parts, and every scan reads
    // one part ahead with one fetch task and no block caching.
    let recorder = ScanRecorder::new(&db, None);
    let summary = crate::search::vector::warm_object_store_parts(
        &recorder,
        std::slice::from_ref(&first),
        4096,
        u64::MAX,
    )
    .await;
    assert_eq!(summary.read, PartWarm::Complete(3 * 4096));
    assert_eq!(*recorder.scans.lock().unwrap(), vec![(false, 4096, 1); 3]);

    // A range is admitted only when its whole parts fit, so the charge never
    // passes the budget: each of the three ranges here fits in one part.
    for (budget, warmed) in [
        (0, PartWarm::BudgetExhausted(0)),
        (4095, PartWarm::BudgetExhausted(0)),
        (4096, PartWarm::BudgetExhausted(4096)),
        (4096 + 2048, PartWarm::BudgetExhausted(4096)),
        (2 * 4096 - 1, PartWarm::BudgetExhausted(4096)),
        (2 * 4096, PartWarm::BudgetExhausted(2 * 4096)),
        (3 * 4096 - 1, PartWarm::BudgetExhausted(2 * 4096)),
        (3 * 4096, PartWarm::Complete(3 * 4096)),
    ] {
        let summary = crate::search::vector::warm_object_store_parts(
            &db,
            std::slice::from_ref(&first),
            4096,
            budget,
        )
        .await;
        assert_eq!(summary.read, warmed, "budget {budget}");
    }

    // A budget stops before the row that would pass it, never after.
    for budget in [0, 1, first_bytes / 2, first_bytes - 1] {
        let summary = warm(vec![first.clone()], budget).await;
        let PartWarm::BudgetExhausted(read) = summary.read else {
            panic!("budget {budget} of {first_bytes} bytes must stop the warm");
        };
        assert!(
            read <= budget && budget - read < 32 + 64 + 64,
            "{read} of {budget}"
        );
    }
    assert_eq!(
        warm(vec![first.clone()], first_bytes).await.read,
        PartWarm::Complete(first_bytes)
    );

    // Targets are charged in order against one budget.
    let summary = warm(vec![first.clone(), second.clone()], u64::MAX).await;
    assert_eq!(summary.read, PartWarm::Complete(first_bytes + second_bytes));
    assert_eq!(summary.warmed_targets, 2);
    let summary = warm(vec![first.clone(), second.clone()], first_bytes).await;
    assert_eq!(summary.read, PartWarm::BudgetExhausted(first_bytes));
    assert_eq!(summary.warmed_targets, 2);
    let summary = warm(vec![second.clone(), first.clone()], second_bytes).await;
    assert_eq!(summary.read, PartWarm::BudgetExhausted(second_bytes));

    // An index with no rows reads nothing. A target whose payload scan fails
    // is skipped but charged the hot lane it already read, and the next
    // target is warmed within what is left.
    let (_, empty) = active_vector(scope, 3, 13, false);
    assert_eq!(
        warm(vec![empty.clone()], u64::MAX).await.read,
        PartWarm::Complete(0)
    );
    let failing = ScanRecorder::new(&db, Some(2));
    let summary = crate::search::vector::warm_object_store_parts(
        &failing,
        &[first.clone(), second.clone()],
        1,
        u64::MAX,
    )
    .await;
    assert_eq!(summary.read, PartWarm::Complete(hot_bytes + second_bytes));
    assert_eq!((summary.warmed_targets, summary.failed_targets), (1, 1));
    let failing = ScanRecorder::new(&db, Some(2));
    let summary = crate::search::vector::warm_object_store_parts(
        &failing,
        &[first.clone(), second],
        1,
        hot_bytes,
    )
    .await;
    assert_eq!(summary.read, PartWarm::BudgetExhausted(hot_bytes));
    assert_eq!((summary.warmed_targets, summary.failed_targets), (0, 1));
    let unreadable = crate::search::vector::test_support::read_fault::FaultingRead::new(
        &db,
        crate::search::vector::test_support::read_fault::ReadFault::Scan,
    );
    let summary = crate::search::vector::warm_object_store_parts(
        &unreadable,
        &[first, empty],
        4096,
        u64::MAX,
    )
    .await;
    assert_eq!(summary.read, PartWarm::Complete(0));
    assert_eq!((summary.warmed_targets, summary.failed_targets), (0, 2));
    db.close().await.expect("warm fixture closes");
}

#[tokio::test]
async fn active_hydration_publishes_exact_snapshot_and_refreshes_immutably() {
    let db = test_support::memory_db("vector-cache-active-hydration").await;
    let scope = crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped;
    let physical_index_id = 71;
    let (active, handle) = active_vector(scope, 7, physical_index_id, false);
    let first_key = DataKey::Data {
        scope,
        kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
            physical_index_id,
            1,
        ))),
    }
    .to_bytes();
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(first_key, Bytes::from_static(b"first"))
        .unwrap();
    transaction.commit().await.unwrap();

    let registry = VectorCacheRegistry::default();
    let first_snapshot = db.snapshot().unwrap();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active.clone()],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    let first_guard = registry.resident_guard_for(&handle).unwrap();
    assert_eq!(first_guard.store().visible_seq(), first_snapshot.seq());
    assert_eq!(
        first_guard.store().get_upper_vector(1).as_deref(),
        Some(b"first".as_slice())
    );

    let second_key = DataKey::Data {
        scope,
        kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
            physical_index_id,
            2,
        ))),
    }
    .to_bytes();
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(second_key, Bytes::from_static(b"second"))
        .unwrap();
    transaction.commit().await.unwrap();
    let second_snapshot = db.snapshot().unwrap();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active.clone()],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    let second_guard = registry.resident_guard_for(&handle).unwrap();
    assert_eq!(second_guard.store().visible_seq(), second_snapshot.seq());
    assert!(second_guard.store().get_upper_vector(2).is_some());
    assert!(first_guard.store().get_upper_vector(2).is_none());

    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Bounded(0),
        None,
    )
    .await
    .unwrap();
    let empty_guard = registry.resident_guard_for(&handle).unwrap();
    assert_eq!(empty_guard.store().estimated_bytes(), 0);
    assert!(empty_guard.store().get_upper_vector(1).is_none());
    assert!(empty_guard.store().get_upper_vector(2).is_none());
    assert!(second_guard.store().get_upper_vector(2).is_some());
}

#[tokio::test]
async fn reader_hydration_publishes_exact_reader_sequences_and_sweeps_inactive_entries() {
    let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
    let db = Db::builder("vector-cache-reader-hydration", Arc::clone(&object_store))
        .build()
        .await
        .unwrap();
    let scope = DataScope::LegacyUnscoped;
    let (active, handle) = active_vector(scope, 7, 71, false);
    let (inactive, inactive_handle) = active_vector(scope, 8, 81, false);
    let upper_vector = |physical_index_id, node_id| {
        DataKey::Data {
            scope,
            kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
                physical_index_id,
                node_id,
            ))),
        }
        .to_bytes()
    };
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(upper_vector(71, 1), Bytes::from_static(b"first"))
        .unwrap();
    transaction
        .put(upper_vector(81, 1), Bytes::from_static(b"inactive"))
        .unwrap();
    transaction.commit().await.unwrap();
    db.flush().await.unwrap();
    let reader = slatedb::DbReader::open(
        "vector-cache-reader-hydration",
        object_store,
        slatedb::DbReaderMode::ManagedCheckpoint,
        slatedb::config::DbReaderOptions {
            manifest_poll_interval: std::time::Duration::from_millis(10),
            wal_poll_interval: std::time::Duration::from_millis(10),
            ..slatedb::config::DbReaderOptions::default()
        },
    )
    .await
    .unwrap();
    let registry = VectorCacheRegistry::default();

    hydrate_active_generations(
        VectorCacheSnapshotSource::Reader(&reader),
        scope,
        vec![active.clone(), inactive.clone()],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    let first_seq = reader.snapshot().await.unwrap().seq();
    let first = registry.resident_guard_for(&handle).unwrap();
    assert_eq!(first.store().visible_seq(), first_seq);
    assert_eq!(
        first.store().get_upper_vector(1).as_deref(),
        Some(b"first".as_slice())
    );
    assert!(registry.resident_guard_for(&inactive_handle).is_ok());
    hydrate_active_generations(
        VectorCacheSnapshotSource::Reader(&reader),
        scope,
        vec![active.clone(), inactive],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    assert!(
        Arc::ptr_eq(
            first.store(),
            registry.resident_guard_for(&handle).unwrap().store()
        ),
        "an unchanged reader sequence retains the published store"
    );

    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(upper_vector(71, 2), Bytes::from_static(b"second"))
        .unwrap();
    transaction.commit().await.unwrap();
    db.flush().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while reader.snapshot().await.unwrap().seq() == first_seq {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("reader applies the writer commit");
    hydrate_active_generations(
        VectorCacheSnapshotSource::Reader(&reader),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap();

    let second = registry.resident_guard_for(&handle).unwrap();
    assert_eq!(
        second.store().visible_seq(),
        reader.snapshot().await.unwrap().seq()
    );
    assert!(second.store().visible_seq() > first_seq);
    assert_eq!(
        second.store().get_upper_vector(2).as_deref(),
        Some(b"second".as_slice())
    );
    assert!(
        first.store().get_upper_vector(2).is_none(),
        "a retained guard keeps its immutable older snapshot"
    );
    assert!(
        matches!(
            registry.resident_guard_for(&inactive_handle),
            Err(super::super::registry::VectorCacheReadGuardError::Absent)
        ),
        "readers release generations that left the Active inventory"
    );
    drop((first, second));
    reader.close().await.unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn commit_fenced_hydration_retains_across_unfenced_sequences_and_rescans_after_commits() {
    let db = test_support::memory_db("vector-cache-commit-fenced-hydration").await;
    let scope = DataScope::LegacyUnscoped;
    let (active, handle) = active_vector(scope, 7, 71, false);
    let upper_vector = |node_id| {
        DataKey::Data {
            scope,
            kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
                71, node_id,
            ))),
        }
        .to_bytes()
    };
    db.put(upper_vector(1), Bytes::from_static(b"first"))
        .await
        .unwrap();
    let registry = VectorCacheRegistry::new(VectorCacheRole::Writer);
    let hydrate = || {
        hydrate_active_generations(
            VectorCacheSnapshotSource::Writer(&db),
            scope,
            vec![active.clone()],
            &registry,
            VectorCacheHydrationBudget::Unbounded,
            None,
        )
    };
    hydrate().await.unwrap();
    let first = registry.resident_guard_for(&handle).unwrap();

    db.put(b"unrelated-graph-row", Bytes::from_static(b"row"))
        .await
        .unwrap();
    let newer_seq = db.snapshot().unwrap().seq();
    assert!(newer_seq > first.store().visible_seq());
    hydrate().await.unwrap();
    assert!(
        Arc::ptr_eq(
            first.store(),
            registry.resident_guard_for(&handle).unwrap().store()
        ),
        "an unfenced sequence advance does not rescan a commit-fenced store"
    );
    assert!(registry.read_guard_for(&handle, newer_seq).is_ok());

    let writes = super::super::commit::VectorCacheWriteSet::default();
    writes.dirty_rows_for(&handle).mark_node_dirty(2);
    let fences = writes
        .entries()
        .iter()
        .filter_map(|write| registry.prepare_commit(write))
        .collect::<super::super::commit::VectorCacheFences>();
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(upper_vector(2), Bytes::from_static(b"second"))
        .unwrap();
    crate::transaction::applied::commit(transaction, fences)
        .await
        .unwrap();
    hydrate().await.unwrap();

    let rescanned = registry.resident_guard_for(&handle).unwrap();
    assert!(!Arc::ptr_eq(first.store(), rescanned.store()));
    assert_eq!(
        rescanned.store().get_upper_vector(2).as_deref(),
        Some(b"second".as_slice())
    );
    assert!(first.store().get_upper_vector(2).is_none());
    drop((first, rescanned));
    db.close().await.unwrap();
}

#[tokio::test]
async fn hydration_rejects_an_active_generation_from_another_scope() {
    let db = test_support::memory_db("vector-cache-foreign-scope").await;
    let (foreign, handle) = active_vector(DataScope::Tenant(TenantId::from_u128(9)), 5, 55, false);
    let registry = VectorCacheRegistry::default();

    let error = hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        DataScope::LegacyUnscoped,
        vec![foreign],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap_err();

    assert!(matches!(error, HelixDbError::InvariantViolation(_)));
    assert!(registry.resident_guard_for(&handle).is_err());
}

#[tokio::test]
async fn partitioned_hydration_requires_a_cross_checked_v2_mapping() {
    let db = test_support::memory_db("vector-cache-partitioned-hydration").await;
    let scope = crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped;
    let index_id = IndexId::new(9).unwrap();
    let physical_index_id = VectorPhysicalIndexId::new(91).unwrap();
    let (active, handle) = active_vector(scope, index_id.get(), physical_index_id.get(), true);
    let partition = VectorTenantPartition::try_new(Bytes::from_static(b"tenant-a")).unwrap();
    let mapping_key = IndexKey::Data {
        scope,
        kind: ScopedKey::VectorPartitionMapping(VectorPartitionMappingKey {
            index_id,
            generation: IndexGenerationId::initial(),
            partition: partition.fingerprint(),
        }),
    }
    .to_bytes();
    let mapping = encode_partition_mapping(&VectorPartitionMappingValue {
        index_id,
        generation: IndexGenerationId::initial(),
        partition,
        physical_index_id,
    });
    let vector_key = DataKey::Data {
        scope,
        kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
            physical_index_id.get(),
            3,
        ))),
    }
    .to_bytes();
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction.put(mapping_key, mapping).unwrap();
    transaction
        .put(vector_key, Bytes::from_static(b"partitioned"))
        .unwrap();
    transaction.commit().await.unwrap();

    let registry = VectorCacheRegistry::default();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap();
    let guard = registry.resident_guard_for(&handle).unwrap();
    assert_eq!(
        guard.store().get_upper_vector(3).as_deref(),
        Some(b"partitioned".as_slice())
    );
}

#[tokio::test]
async fn hydration_sorts_targets_before_dividing_the_budget() {
    let db = test_support::memory_db("vector-cache-fair-hydration").await;
    let scope = DataScope::LegacyUnscoped;
    let low_physical_id = 101;
    let high_physical_id = 202;
    let (low_active, low_handle) = active_vector(scope, 10, low_physical_id, false);
    let (high_active, high_handle) = active_vector(scope, 20, high_physical_id, false);
    let low_key = DataKey::Data {
        scope,
        kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
            low_physical_id,
            1,
        ))),
    }
    .to_bytes();
    let high_key = DataKey::Data {
        scope,
        kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
            high_physical_id,
            1,
        ))),
    }
    .to_bytes();
    let value = Bytes::from_static(b"equal-size");
    assert_eq!(low_key.len(), high_key.len());
    let row_bytes = super::super::store::isolated_upper_row_admission_bytes(
        u64::try_from(value.len()).unwrap(),
    );
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction.put(low_key, value.clone()).unwrap();
    transaction.put(high_key, value.clone()).unwrap();
    transaction.commit().await.unwrap();

    let registry = VectorCacheRegistry::default();
    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![high_active, low_active],
        &registry,
        VectorCacheHydrationBudget::Bounded(row_bytes * 2 - 1),
        None,
    )
    .await
    .unwrap();

    let low = registry.resident_guard_for(&low_handle).unwrap();
    assert_eq!(low.store().estimated_bytes(), row_bytes);
    assert_eq!(low.store().get_upper_vector(1).as_deref(), Some(&value[..]));
    assert_eq!(
        registry
            .resident_guard_for(&high_handle)
            .unwrap()
            .store()
            .estimated_bytes(),
        0
    );
}

#[tokio::test]
async fn the_same_physical_id_is_valid_in_distinct_scopes() {
    let db = test_support::memory_db("vector-cache-scoped-physical-id").await;
    let first_scope = DataScope::Tenant(TenantId::from_u128(1));
    let second_scope = DataScope::Tenant(TenantId::from_u128(2));
    let physical_index_id = 303;
    let (first_active, first_handle) = active_vector(first_scope, 30, physical_index_id, false);
    let (second_active, second_handle) = active_vector(second_scope, 30, physical_index_id, false);
    let first_key = DataKey::Data {
        scope: first_scope,
        kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
            physical_index_id,
            1,
        ))),
    }
    .to_bytes();
    let second_key = DataKey::Data {
        scope: second_scope,
        kind: DataKeyKind::Vector(VectorKey::UpperVector(VectorUpperVectorKey::new(
            physical_index_id,
            1,
        ))),
    }
    .to_bytes();
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(first_key, Bytes::from_static(b"first-scope"))
        .unwrap();
    transaction
        .put(second_key, Bytes::from_static(b"second-scope"))
        .unwrap();
    transaction.commit().await.unwrap();

    let registry = VectorCacheRegistry::default();
    for (scope, active) in [(second_scope, second_active), (first_scope, first_active)] {
        hydrate_active_generations(
            VectorCacheSnapshotSource::Writer(&db),
            scope,
            vec![active],
            &registry,
            VectorCacheHydrationBudget::Unbounded,
            None,
        )
        .await
        .unwrap();
    }

    let first = registry.resident_guard_for(&first_handle).unwrap();
    let second = registry.resident_guard_for(&second_handle).unwrap();
    assert_eq!(
        first.store().get_upper_vector(1).as_deref(),
        Some(b"first-scope".as_slice())
    );
    assert_eq!(
        second.store().get_upper_vector(1).as_deref(),
        Some(b"second-scope".as_slice())
    );
}

#[tokio::test]
async fn duplicate_physical_ids_in_one_scope_fail_before_publication() {
    let db = test_support::memory_db("vector-cache-duplicate-physical-id").await;
    let scope = DataScope::LegacyUnscoped;
    let (first_active, first_handle) = active_vector(scope, 40, 404, false);
    let (second_active, second_handle) = active_vector(scope, 41, 404, false);
    let registry = VectorCacheRegistry::default();

    let error = hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![first_active, second_active],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap_err();

    assert!(matches!(error, HelixDbError::IndexCatalogCorruption(_)));
    assert!(registry.resident_guard_for(&first_handle).is_err());
    assert!(registry.resident_guard_for(&second_handle).is_err());
}

#[tokio::test]
async fn mismatched_partition_mapping_fails_before_publication() {
    let db = test_support::memory_db("vector-cache-mismatched-partition").await;
    let scope = DataScope::LegacyUnscoped;
    let index_id = IndexId::new(50).unwrap();
    let physical_index_id = VectorPhysicalIndexId::new(505).unwrap();
    let (active, handle) = active_vector(scope, index_id.get(), physical_index_id.get(), true);
    let key_partition = VectorTenantPartition::try_new(Bytes::from_static(b"tenant-key")).unwrap();
    let value_partition =
        VectorTenantPartition::try_new(Bytes::from_static(b"tenant-value")).unwrap();
    let mapping_key = IndexKey::Data {
        scope,
        kind: ScopedKey::VectorPartitionMapping(VectorPartitionMappingKey {
            index_id,
            generation: IndexGenerationId::initial(),
            partition: key_partition.fingerprint(),
        }),
    }
    .to_bytes();
    let mapping = encode_partition_mapping(&VectorPartitionMappingValue {
        index_id,
        generation: IndexGenerationId::initial(),
        partition: value_partition,
        physical_index_id,
    });
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction.put(mapping_key, mapping).unwrap();
    transaction.commit().await.unwrap();

    let registry = VectorCacheRegistry::default();
    let error = hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        None,
    )
    .await
    .unwrap_err();

    assert!(matches!(error, HelixDbError::IndexCatalogCorruption(_)));
    assert!(registry.resident_guard_for(&handle).is_err());
}

#[tokio::test]
async fn reader_advance_resolves_only_above_the_current_sequence() {
    let (status, mut observed) = watch::channel((5_u64, 0_u64));
    assert_eq!(
        reader_advances_past(&mut observed, |(sequence, _)| *sequence, 4).await,
        5,
        "a sequence already above the bound resolves at once"
    );

    let mut advance = Box::pin(reader_advances_past(
        &mut observed,
        |(sequence, _)| *sequence,
        5,
    ));
    for manifest in 1..=3 {
        status.send_replace((5, manifest));
        assert!(
            futures::poll!(advance.as_mut()).is_pending(),
            "a manifest-only status change keeps the sequence"
        );
    }
    status.send_replace((7, 3));
    assert_eq!(advance.await, 7);
}

#[tokio::test]
async fn reader_advance_never_resolves_after_its_status_channel_closes() {
    let (status, mut observed) = watch::channel(5_u64);
    drop(status);

    let mut advance = Box::pin(reader_advances_past(&mut observed, |sequence| *sequence, 5));
    assert!(futures::poll!(advance.as_mut()).is_pending());
    assert!(futures::poll!(advance.as_mut()).is_pending());
}

#[tokio::test]
async fn shutdown_before_hydration_publishes_nothing() {
    let db = test_support::memory_db("vector-cache-shutdown-hydration").await;
    let scope = DataScope::LegacyUnscoped;
    let (active, handle) = active_vector(scope, 60, 606, false);
    let registry = VectorCacheRegistry::default();
    let (_shutdown_tx, mut shutdown_rx) = watch::channel(true);

    hydrate_active_generations(
        VectorCacheSnapshotSource::Writer(&db),
        scope,
        vec![active],
        &registry,
        VectorCacheHydrationBudget::Unbounded,
        Some(&mut shutdown_rx),
    )
    .await
    .unwrap();

    assert!(registry.resident_guard_for(&handle).is_err());
}
