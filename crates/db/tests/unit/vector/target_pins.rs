//! Pins of the physical targets listed for a scope's Active vector generations.
//!
//! Cache hydration and the object-store part warm both enumerate their
//! targets through `active_vector_targets`. These pins fix the order of the
//! list, which handles it skips, and the exact error, variant and message, of
//! every refused inventory, so the function can change owner without changing
//! what either caller sees.

use std::sync::Arc;

use bytes::Bytes;
use slatedb::object_store::memory::InMemory;
use slatedb::{Db, IsolationLevel};

use super::active_vector_targets;
use crate::config::{SecondaryIndexDefinition, VectorIndexDefinition};
use crate::encoding::v2::keys::scope::{DataScope, TenantId};
use crate::encoding::v2::keys::{ManagedIndexKey, ScopedKey, VectorPartitionMappingKey};
use crate::encoding::v2::values::{encode_partition_mapping, encode_secondary_entry};
use crate::error::HelixDbError;
use crate::index_lifecycle::work::{
    SecondaryEntryValue, VectorPartitionMappingValue, VectorTenantPartition,
};
use crate::index_lifecycle::{
    ActiveIndexHandle, IndexEntityId, IndexGenerationId, IndexId, IndexOperationId, IndexRecordV2,
    IndexRevision, IndexStateTransition, PhysicalGeneration, ValidatedDynamicIndexDefinition,
    VectorGenerationDescriptor, VectorPhysicalIndexId, VectorPhysicalLayout,
};
use crate::search::vector::VectorDistanceMetric;

async fn raw_db(name: &str) -> Db {
    Db::builder(name, Arc::new(InMemory::new()))
        .build()
        .await
        .expect("target pin database opens")
}

/// An Active vector handle: unpartitioned on `physical_index_id`, or
/// partitioned when it is `None`.
fn active_vector(
    scope: DataScope,
    index_id: u64,
    physical_index_id: Option<u64>,
    metric: VectorDistanceMetric,
) -> ActiveIndexHandle {
    let definition = VectorIndexDefinition::new_node("Document", "embedding", 3, metric)
        .expect("target pin definition validates");
    let definition = match physical_index_id {
        Some(_) => definition,
        None => definition
            .with_tenant_property("tenant")
            .expect("partitioned target pin definition validates"),
    };
    let definition = ValidatedDynamicIndexDefinition::try_from(definition)
        .expect("target pin definition converts to V2");
    let ValidatedDynamicIndexDefinition::Vector(vector) = &definition else {
        panic!("target pin fixture constructs a vector definition");
    };
    let layout = match physical_index_id {
        Some(id) => VectorPhysicalLayout::Unpartitioned {
            physical_index_id: VectorPhysicalIndexId::new(id).unwrap(),
        },
        None => VectorPhysicalLayout::Partitioned,
    };
    let descriptor = VectorGenerationDescriptor::for_definition(vector);
    let record = IndexRecordV2::building(
        IndexId::new(index_id).unwrap(),
        definition,
        IndexRevision::initial(),
        PhysicalGeneration::Vector {
            generation: IndexGenerationId::initial(),
            layout,
            descriptor,
        },
        IndexOperationId::new_v4(),
    )
    .unwrap()
    .transition(IndexStateTransition::Activate)
    .unwrap();
    ActiveIndexHandle::try_from_record(scope, &record).unwrap()
}

fn active_secondary(scope: DataScope) -> ActiveIndexHandle {
    let definition = SecondaryIndexDefinition::node_equality("User", "email")
        .unwrap()
        .try_into()
        .unwrap();
    let record = IndexRecordV2::building(
        IndexId::new(900).unwrap(),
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
    ActiveIndexHandle::try_from_record(scope, &record).unwrap()
}

/// `active` with the descriptor of a Cosine definition, which its own
/// Euclidean definition contradicts.
fn with_cosine_descriptor(mut active: ActiveIndexHandle) -> ActiveIndexHandle {
    let definition =
        VectorIndexDefinition::new_node("Document", "embedding", 3, VectorDistanceMetric::Cosine)
            .unwrap();
    let ValidatedDynamicIndexDefinition::Vector(definition) =
        ValidatedDynamicIndexDefinition::try_from(definition).unwrap()
    else {
        panic!("the Cosine fixture constructs a vector definition");
    };
    let ActiveIndexHandle::Vector { descriptor, .. } = &mut active else {
        panic!("the descriptor fixture receives a vector handle");
    };
    *descriptor = VectorGenerationDescriptor::for_definition(&definition);
    active
}

fn mapping_key(scope: DataScope, index_id: u64, partition: &VectorTenantPartition) -> Bytes {
    ManagedIndexKey::Data {
        scope,
        kind: ScopedKey::VectorPartitionMapping(VectorPartitionMappingKey {
            index_id: IndexId::new(index_id).unwrap(),
            generation: IndexGenerationId::initial(),
            partition: partition.fingerprint(),
        }),
    }
    .to_bytes()
}

fn tenant(bytes: &'static [u8]) -> VectorTenantPartition {
    VectorTenantPartition::try_new(Bytes::from_static(bytes)).unwrap()
}

async fn put(db: &Db, key: Bytes, value: Bytes) {
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction.put(key, value).unwrap();
    transaction.commit().await.unwrap();
}

/// Stores the mapping of `partition` to `physical_index_id`, keyed by
/// `key_partition` and owned by `(value_index_id, value_generation)`.
#[allow(
    clippy::too_many_arguments,
    reason = "each pin varies one mapping field independently"
)]
async fn put_mapping(
    db: &Db,
    scope: DataScope,
    index_id: u64,
    key_partition: &VectorTenantPartition,
    partition: VectorTenantPartition,
    value_index_id: u64,
    value_generation: IndexGenerationId,
    physical_index_id: u64,
) {
    put(
        db,
        mapping_key(scope, index_id, key_partition),
        encode_partition_mapping(&VectorPartitionMappingValue {
            index_id: IndexId::new(value_index_id).unwrap(),
            generation: value_generation,
            partition,
            physical_index_id: VectorPhysicalIndexId::new(physical_index_id).unwrap(),
        }),
    )
    .await;
}

async fn put_valid_mapping(
    db: &Db,
    scope: DataScope,
    index_id: u64,
    partition: &'static [u8],
    physical_index_id: u64,
) {
    let partition = tenant(partition);
    put_mapping(
        db,
        scope,
        index_id,
        &partition,
        partition.clone(),
        index_id,
        IndexGenerationId::initial(),
        physical_index_id,
    )
    .await;
}

/// The listed targets as `(scope, index, generation, physical id, revision,
/// physical name)`, or the refusal's `Debug` form.
async fn listed(
    db: &Db,
    scope: DataScope,
    active: Vec<ActiveIndexHandle>,
) -> Result<Vec<(DataScope, u64, u64, u64, u64, String)>, String> {
    let snapshot = db.snapshot().unwrap();
    active_vector_targets(snapshot.as_ref(), scope, active)
        .await
        .map(|targets| {
            targets
                .iter()
                .map(|handle| {
                    let identity = handle.identity();
                    (
                        identity.scope(),
                        identity.index_id().get(),
                        identity.generation().get(),
                        identity.physical_index_id().get(),
                        identity.record_revision().get(),
                        handle.physical_name().to_string(),
                    )
                })
                .collect()
        })
        .map_err(|error: HelixDbError| format!("{error:?}"))
}

/// Targets come out sorted by scope, index, generation, physical id and
/// revision whatever order the handles and mappings arrive in; other
/// families are skipped, even from another scope.
#[tokio::test]
async fn targets_are_sorted_and_other_families_skipped() {
    let scope = DataScope::Tenant(TenantId::from_u128(3));
    let db = raw_db("vector-target-pins-order").await;
    put_valid_mapping(&db, scope, 3, b"tenant-z", 35).await;
    put_valid_mapping(&db, scope, 3, b"tenant-a", 33).await;
    put_valid_mapping(&db, scope, 3, b"tenant-m", 34).await;
    // Another scope's mapping of the same index is not listed.
    put_valid_mapping(&db, DataScope::LegacyUnscoped, 3, b"tenant-q", 36).await;
    let active = vec![
        active_vector(scope, 9, Some(91), VectorDistanceMetric::Euclidean),
        active_secondary(scope),
        active_secondary(DataScope::LegacyUnscoped),
        active_vector(scope, 3, None, VectorDistanceMetric::Cosine),
        active_vector(scope, 5, Some(50), VectorDistanceMetric::Manhattan),
    ];
    let physical_order = listed(&db, scope, active)
        .await
        .unwrap()
        .into_iter()
        .map(
            |(target_scope, index_id, generation, physical, revision, name)| {
                assert_eq!(target_scope, scope);
                assert_eq!((generation, revision), (1, 2));
                (index_id, physical, name)
            },
        )
        .collect::<Vec<_>>();
    assert_eq!(
        physical_order,
        vec![
            (3, 33, "v2-vector-3-1-33".to_string()),
            (3, 34, "v2-vector-3-1-34".to_string()),
            (3, 35, "v2-vector-3-1-35".to_string()),
            (5, 50, "v2-vector-5-1-50".to_string()),
            (9, 91, "v2-vector-9-1-91".to_string()),
        ]
    );

    assert_eq!(listed(&db, scope, Vec::new()).await.unwrap(), Vec::new());
    assert_eq!(
        listed(&db, scope, vec![active_secondary(scope)])
            .await
            .unwrap(),
        Vec::new()
    );
    // A partitioned generation with no mapping has no target.
    assert_eq!(
        listed(
            &db,
            scope,
            vec![active_vector(scope, 4, None, VectorDistanceMetric::Cosine)]
        )
        .await
        .unwrap(),
        Vec::new()
    );
    db.close().await.unwrap();
}

/// Every refused inventory, with its exact error.
#[tokio::test]
async fn refused_inventories_keep_their_errors() {
    let scope = DataScope::LegacyUnscoped;
    let other_scope = DataScope::Tenant(TenantId::from_u128(9));
    let db = raw_db("vector-target-pins-refusals").await;

    // A vector generation of another scope, even after a valid one.
    assert_eq!(
        listed(
            &db,
            scope,
            vec![
                active_vector(scope, 1, Some(11), VectorDistanceMetric::Cosine),
                active_vector(other_scope, 2, Some(21), VectorDistanceMetric::Cosine),
            ]
        )
        .await,
        Err("InvariantViolation(\"vector targets received an Active generation from another scope\")"
            .to_string())
    );

    // Two unpartitioned generations on one physical id.
    assert_eq!(
        listed(
            &db,
            scope,
            vec![
                active_vector(scope, 1, Some(11), VectorDistanceMetric::Cosine),
                active_vector(scope, 2, Some(11), VectorDistanceMetric::Euclidean),
            ]
        )
        .await,
        Err("IndexCatalogCorruption(\"two Active vector generations in one scope own the same physical index ID\")"
            .to_string())
    );

    // A partition on the physical id of an unpartitioned generation listed
    // before it, and the reverse order.
    put_valid_mapping(&db, scope, 4, b"shared", 11).await;
    assert_eq!(
        listed(
            &db,
            scope,
            vec![
                active_vector(scope, 1, Some(11), VectorDistanceMetric::Cosine),
                active_vector(scope, 4, None, VectorDistanceMetric::Cosine),
            ]
        )
        .await,
        Err("IndexCatalogCorruption(\"two Active vector partitions in one scope own the same physical index ID\")"
            .to_string())
    );
    assert_eq!(
        listed(
            &db,
            scope,
            vec![
                active_vector(scope, 4, None, VectorDistanceMetric::Cosine),
                active_vector(scope, 1, Some(11), VectorDistanceMetric::Cosine),
            ]
        )
        .await,
        Err("IndexCatalogCorruption(\"two Active vector generations in one scope own the same physical index ID\")"
            .to_string())
    );

    // Two partitions of one generation on one physical id.
    put_valid_mapping(&db, scope, 5, b"first", 51).await;
    put_valid_mapping(&db, scope, 5, b"second", 51).await;
    assert_eq!(
        listed(
            &db,
            scope,
            vec![active_vector(scope, 5, None, VectorDistanceMetric::Cosine)]
        )
        .await,
        Err("IndexCatalogCorruption(\"two Active vector partitions in one scope own the same physical index ID\")"
            .to_string())
    );

    // A mapping whose value names another partition, index or generation
    // than its key.
    for (index_id, value_partition, value_index_id, value_generation) in [
        (
            6,
            tenant(b"value-partition"),
            6,
            IndexGenerationId::initial(),
        ),
        (
            7,
            tenant(b"key-partition"),
            70,
            IndexGenerationId::initial(),
        ),
        (
            8,
            tenant(b"key-partition"),
            8,
            IndexGenerationId::new(2).unwrap(),
        ),
    ] {
        put_mapping(
            &db,
            scope,
            index_id,
            &tenant(b"key-partition"),
            value_partition,
            value_index_id,
            value_generation,
            index_id * 10 + 1,
        )
        .await;
        assert_eq!(
            listed(
                &db,
                scope,
                vec![active_vector(
                    scope,
                    index_id,
                    None,
                    VectorDistanceMetric::Cosine
                )]
            )
            .await,
            Err(
                "IndexCatalogCorruption(\"vector partition mapping key and value disagree\")"
                    .to_string()
            ),
            "mapping of index {index_id}"
        );
    }

    // A mapping key holding another value kind.
    put(
        &db,
        mapping_key(scope, 13, &tenant(b"wrong-kind")),
        encode_secondary_entry(&SecondaryEntryValue {
            index_id: IndexId::new(13).unwrap(),
            generation: IndexGenerationId::initial(),
            lane: crate::encoding::v2::keys::SecondaryEntryLane::NodeEquality,
            entity_id: IndexEntityId::initial(),
        }),
    )
    .await;
    assert_eq!(
        listed(
            &db,
            scope,
            vec![active_vector(scope, 13, None, VectorDistanceMetric::Cosine)]
        )
        .await,
        Err("Encoding(UnexpectedValueKind { expected: 15, actual: 5 })".to_string())
    );

    // A descriptor its definition contradicts, unpartitioned and partitioned.
    put_valid_mapping(&db, scope, 15, b"described", 151).await;
    for active in [
        active_vector(scope, 14, Some(141), VectorDistanceMetric::Euclidean),
        active_vector(scope, 15, None, VectorDistanceMetric::Euclidean),
    ] {
        assert_eq!(
            listed(&db, scope, vec![with_cosine_descriptor(active)]).await,
            Err("IndexCatalogCorruption(\"vector generation descriptor does not match its canonical definition\")"
                .to_string())
        );
    }
    db.close().await.unwrap();
}
