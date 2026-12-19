//! Production contracts for queued vector publication's planner boundaries.
//!
//! This test child of the vector planner proves that queue
//! publication fails closed on inconsistent state it cannot reach through a
//! consistent database: a tenant partition whose zero-count metadata still
//! names a graph, disagrees with its generation, or keeps physical rows; a
//! publication or planning target of another family; routed-catalog entries
//! of another family; and non-numeric vector payloads. Fixture rows use the
//! current key and value codecs and are staged only in uncommitted
//! transactions, so no row family or encoding is introduced.

use std::num::NonZeroU64;

use slatedb::object_store::memory::InMemory;
use slatedb::IsolationLevel;

use super::super::driver_contracts::{
    create_build, definition, drive_to_terminal, driver, mapping_values, properties, put_source,
    read_index, read_operation, test_db,
};
use super::super::planning_cache::VectorBuildCache;
use super::super::rows::{generation_prefix, stage_applied};
use super::*;
use crate::config::{SearchIndexBackfillLimits, TextAnalyzerKind};
use crate::encoding::property::property_value::PropertyValue;
use crate::encoding::property::Property;
use crate::encoding::v2::keys::indexes::vector::VectorStorageLane;
use crate::encoding::v2::keys::{GlobalKey, ManagedIndexKey as IndexKey, RecordKind};
use crate::encoding::v2::legacy::vector::transaction_guard::{
    encode_active_txn_guard, LegacyVectorTxnGuardKey,
};
use crate::encoding::v2::values::indexes::vector::metadata::{decode_metadata, encode_metadata};
use crate::index_lifecycle::mutation_catalog::MutationCatalogEntry;
use crate::index_lifecycle::outbox::CommittedOperationStep;
use crate::index_lifecycle::queue::publication::VectorPublicationResources;
use crate::index_lifecycle::queue::storage::AcknowledgementOutput;
use crate::index_lifecycle::queue::QueueTarget;
use crate::index_lifecycle::vector::publication::stage_active_effects;
use crate::index_lifecycle::{
    IndexOperationId, IndexRevision, IndexScopeGates, IndexStateTransition,
    ValidatedDynamicIndexDefinition, ValidatedTextIndexDefinition,
};
use crate::search::vector::{
    SimHasherRegistry, ValidatedVectorGenerationHandle, VectorCacheRegistry, VectorCacheWriteSet,
};

type Euclidean = vector::distance::Euclidean;

/// Returns one Active text record and its handle.
fn text_generation() -> (IndexRecordV2, ActiveIndexHandle) {
    let definition = ValidatedTextIndexDefinition::try_new(
        IndexElementKind::Node,
        "Document",
        "body",
        None::<String>,
        TextAnalyzerKind::Standard,
        false,
    )
    .expect("text definition validates");
    let record = IndexRecordV2::building(
        IndexId::initial(),
        ValidatedDynamicIndexDefinition::Text(definition),
        IndexRevision::initial(),
        PhysicalGeneration::Text {
            generation: IndexGenerationId::initial(),
        },
        IndexOperationId::from_bytes([7; 16]).expect("operation ID is non-nil"),
    )
    .expect("text building record validates")
    .transition(IndexStateTransition::Activate)
    .expect("text record activates");
    let handle = ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &record)
        .expect("Active text record projects a handle");
    (record, handle)
}

/// Proves an emptied tenant partition is reclaimed only when its metadata and
/// rows prove it empty.
///
/// A zero count whose metadata still names an entry point, metadata that
/// disagrees with the Active generation, a malformed transaction guard, and
/// any physical row other than the metadata and a well-formed guard each fail
/// closed before anything is deleted.
#[tokio::test]
async fn empty_tenant_reclamation_fails_closed() {
    let db = test_db("vector-publication-reclamation").await;
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(Some("account_id"));
    put_source(&db, scope, 0, &properties([1.0, 2.0, 3.0], Some(10))).await;
    let (build_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
    let mut claim_sequence = 1;
    assert_eq!(
        drive_to_terminal(&db, &driver(), build_id, &mut claim_sequence).await,
        CommittedOperationStep::Completed
    );
    let active =
        ActiveIndexHandle::try_from_record(scope, &read_index(&db, scope, &definition).await)
            .expect("partitioned Active record projects a handle");
    let [mapping] = &mapping_values(&db, scope, index_id, generation).await[..] else {
        panic!("one tenant partition is mapped");
    };
    let handle = ValidatedVectorGenerationHandle::try_from_active::<Euclidean>(
        &active,
        mapping.physical_index_id,
    )
    .expect("partition mapping validates against the Active handle");
    let physical_index_id = handle.physical_index_id();
    let metadata_key = DataKey::Data {
        scope,
        kind: DataKeyKind::Vector(VectorKey::IndexMetadata(VectorIndexMetadataKey::new(
            physical_index_id,
        ))),
    }
    .to_bytes();
    let guard_key = DataKey::Data {
        scope,
        kind: DataKeyKind::Vector(VectorKey::TxnGuard(LegacyVectorTxnGuardKey::new(
            physical_index_id,
        ))),
    }
    .to_bytes();
    let stored = db
        .get(&metadata_key)
        .await
        .expect("partition metadata is readable")
        .expect("partition metadata exists");
    let metadata = || decode_metadata(&stored).expect("partition metadata decodes");

    // Stages `metadata`, optionally clears every other row of the namespace,
    // and stages an optional guard in a transaction that is never committed,
    // then asks for the partition's reclamation.
    let reclaim = |metadata: vector::VectorIndexMetadata, clear: bool, guard: Option<Bytes>| {
        let (db, handle, metadata_key, guard_key) = (&db, &handle, &metadata_key, &guard_key);
        async move {
            let transaction = db
                .begin(IsolationLevel::Snapshot)
                .expect("reclamation transaction opens");
            if clear {
                for lane in VectorStorageLane::ALL {
                    let prefix =
                        DataKey::data_prefix(scope, lane.prefix_key(physical_index_id).to_bytes());
                    let mut rows = transaction
                        .scan_prefix(&prefix, ..)
                        .await
                        .expect("namespace rows are readable");
                    let mut keys = Vec::new();
                    while let Some(row) = rows.next().await.expect("namespace row is readable") {
                        keys.push(row.key);
                    }
                    for key in keys.into_iter().filter(|key| key != metadata_key) {
                        transaction.delete(key).expect("fixture row delete stages");
                    }
                }
            }
            transaction
                .put(metadata_key, encode_metadata(&metadata).as_slice())
                .expect("fixture metadata stages");
            if let Some(guard) = guard {
                transaction
                    .put(guard_key, guard)
                    .expect("fixture guard stages");
            }
            let write = MeasuredVectorTransaction::new(&transaction);
            crate::index_lifecycle::vector::publication::stage_empty_tenant_reclamation(
                &write, handle,
            )
            .await
        }
    };

    assert!(
        !reclaim(metadata(), false, None)
            .await
            .expect("a populated partition is not reclaimed"),
        "a partition that still counts an entity is kept"
    );
    let mut populated = metadata();
    populated.count = 0;
    assert!(matches!(
        reclaim(populated, false, None).await,
        Err(HelixDbError::InvariantViolation(reason)) if reason.contains("populated metadata")
    ));
    let empty = || {
        let mut empty = metadata();
        empty.count = 0;
        empty.entry_point = None;
        empty.max_layer = 0;
        empty
    };
    let mut foreign = empty();
    foreign.config.property_name = "contradicting_embedding".to_string();
    assert!(matches!(
        reclaim(foreign, false, None).await,
        Err(HelixDbError::IndexCatalogCorruption(reason)) if reason.contains("conflicts")
    ));
    // Every stored configuration field is part of the contract. The count
    // and the graph state are read first: a partition that still counts an
    // entity is kept whatever its configuration says, and a zero count that
    // still names a graph is refused before its configuration is compared.
    for (field, change) in vector::test_support::CONTRACT_FIELD_CHANGES {
        let mut foreign = empty();
        change(&mut foreign.config);
        let result = reclaim(foreign, false, None).await;
        assert!(
            matches!(
                &result,
                Err(HelixDbError::IndexCatalogCorruption(reason))
                    if reason == "empty tenant vector metadata conflicts with its active generation"
            ),
            "{field}: {result:?}"
        );
        let mut counted = metadata();
        change(&mut counted.config);
        assert!(
            !reclaim(counted, false, None)
                .await
                .expect("a counted partition is kept before its contract is compared"),
            "{field}"
        );
        let mut populated = metadata();
        populated.count = 0;
        change(&mut populated.config);
        let result = reclaim(populated, false, None).await;
        assert!(
            matches!(
                &result,
                Err(HelixDbError::InvariantViolation(reason))
                    if reason == "zero-count tenant vector partition retains populated metadata state"
            ),
            "{field}: {result:?}"
        );
    }
    // A row that names another index is refused by the metadata read.
    let mut renamed = metadata();
    renamed.config.index_name = "another-physical-name".to_string();
    assert!(matches!(
        reclaim(renamed, false, None).await,
        Err(HelixDbError::Config(reason)) if reason.starts_with("Vector index id collision")
    ));
    // A partition without metadata is corrupt.
    let transaction = db
        .begin(IsolationLevel::Snapshot)
        .expect("reclamation transaction opens");
    transaction
        .delete(&metadata_key)
        .expect("fixture metadata delete stages");
    let missing = crate::index_lifecycle::vector::publication::stage_empty_tenant_reclamation(
        &MeasuredVectorTransaction::new(&transaction),
        &handle,
    )
    .await;
    assert!(
        matches!(
            &missing,
            Err(HelixDbError::IndexCatalogCorruption(reason))
                if reason == "tenant vector partition lost metadata during deletion"
        ),
        "{missing:?}"
    );
    drop(transaction);
    assert!(matches!(
        reclaim(empty(), false, None).await,
        Err(HelixDbError::InvariantViolation(reason)) if reason.contains("retains a")
    ));
    assert!(matches!(
        reclaim(empty(), true, Some(Bytes::from_static(b"malformed guard"))).await,
        Err(HelixDbError::InvariantViolation(reason))
            if reason.contains("malformed transaction guard")
    ));
    // Only the metadata and a well-formed guard remain: both are deleted.
    assert!(reclaim(empty(), true, Some(encode_active_txn_guard()))
        .await
        .expect("an empty partition with a guard is reclaimed"));
    assert_eq!(
        db.get(&metadata_key)
            .await
            .expect("partition metadata stays readable"),
        Some(stored),
        "no reclamation committed"
    );
    db.close().await.expect("reclamation database closes");
}

/// Proves publication and routed-catalog entry points reject another family.
///
/// Staging queued effects or targeting planning at a text generation fails
/// closed, as do a routed ordinal outside the classified catalog, a
/// classifier entry whose handle is another family's, and a text build route
/// whose record is not building.
#[tokio::test]
async fn other_family_targets_fail_closed() {
    let db = Db::builder("vector-publication-other-family", Arc::new(InMemory::new()))
        .build()
        .await
        .expect("other-family database opens");
    let (text_record, text_handle) = text_generation();
    let cache_writes = VectorCacheWriteSet::default();
    assert!(matches!(
        VectorPlanTarget::publication(&text_handle, &cache_writes),
        Err(HelixDbError::IndexCatalogCorruption(reason)) if reason.contains("another family")
    ));
    let gates = IndexScopeGates::default();
    let permit = gates
        .publication_permit(QueueTarget::new(
            DataScope::LegacyUnscoped,
            IndexId::initial(),
            IndexGenerationId::initial(),
        ))
        .await;
    let transaction = db
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("publication transaction opens");
    let resources = VectorPublicationResources {
        cache_registry: Arc::new(VectorCacheRegistry::default()),
        simhasher_registry: Arc::new(SimHasherRegistry::default()),
        batch_reads: crate::batch_reads::BatchReads::Single,
        planning_cache: Arc::new(VectorBuildCache::new(
            NonZeroU64::new(1 << 20).expect("positive"),
        )),
        presearch_workers: None,
    };
    assert!(matches!(
        stage_active_effects(
            &db,
            &transaction,
            &permit,
            &text_handle,
            &[],
            SearchIndexBackfillLimits::default().batch(),
            AcknowledgementOutput {
                operations: 1,
                bytes: 1,
            },
            &resources,
            &cache_writes,
            None,
            NonZeroU64::MIN,
        )
        .await,
        Err(HelixDbError::IndexCatalogCorruption(reason)) if reason.contains("another family")
    ));
    drop(transaction);

    let mut routed = crate::index_lifecycle::vector::VectorMutationSet::default();
    assert!(matches!(
        routed.queued_target(0),
        Err(HelixDbError::IndexCatalogCorruption(reason)) if reason.contains("outside its catalog")
    ));
    let ValidatedDynamicIndexDefinition::Vector(vector_definition) = definition(None) else {
        unreachable!("fixture definition is vector");
    };
    assert!(matches!(
        routed.include_catalog_entry(
            MutationCatalogEntry::Active {
                record: &text_record,
                handle: &text_handle,
            },
            &vector_definition,
        ),
        Err(HelixDbError::IndexCatalogCorruption(reason)) if reason.contains("another family handle")
    ));
    // A text build route whose record is not building has no owning build.
    let mut text_routed = crate::index_lifecycle::text::mutation::TextMutationSet::default();
    text_routed
        .include_catalog_entry(MutationCatalogEntry::Building(&text_record))
        .expect("the text classifier checks only the family");
    assert!(matches!(
        text_routed.queued_target(
            crate::index_lifecycle::mutation_catalog::MutationRouteTarget::TextBuilding(0)
        ),
        Err(HelixDbError::IndexCatalogCorruption(reason)) if reason.contains("not building")
    ));
    db.close().await.expect("other-family database closes");
}

/// Proves queued vector payloads accept every numeric array representation
/// and reject non-numeric ones.
#[tokio::test]
async fn vector_payload_conversions_are_numeric() {
    let ValidatedDynamicIndexDefinition::Vector(definition) = definition(None) else {
        unreachable!("fixture definition is vector");
    };
    let document = |embedding: PropertyValue| {
        crate::index_lifecycle::vector::vector_document(
            &definition,
            &[
                Property::new("$label", PropertyValue::String("Document".to_string())),
                Property::new("embedding", embedding),
            ],
        )
    };
    for embedding in [
        PropertyValue::F64Array(vec![1.0, 2.0, 3.0]),
        PropertyValue::I64Array(vec![1, 2, 3]),
        PropertyValue::Array(vec![
            PropertyValue::I64(1),
            PropertyValue::F64(2.0),
            PropertyValue::F32(3.0),
        ]),
    ] {
        let converted = document(embedding.clone())
            .expect("numeric arrays convert")
            .expect("labelled documents are indexed");
        assert_eq!(converted.vector(), [1.0, 2.0, 3.0], "{embedding:?}");
    }
    for embedding in [
        PropertyValue::Array(vec![
            PropertyValue::I64(1),
            PropertyValue::String("two".to_string()),
            PropertyValue::F32(3.0),
        ]),
        PropertyValue::String("1,2,3".to_string()),
    ] {
        assert!(
            matches!(document(embedding.clone()), Err(HelixDbError::Query(_))),
            "{embedding:?}"
        );
    }
}

/// An entity's layer is stored in its entry-candidate row and in the
/// keys of its upper-layer rows, and queue publication derives it again
/// for every later write of the entity. Pins which of the first 256
/// entities are placed on layers 1 and 2, without and with a partition;
/// the rest are on layer 0.
#[test]
fn deterministic_layers_are_frozen() {
    let ValidatedDynamicIndexDefinition::Vector(definition) = definition(None) else {
        unreachable!("the fixture defines a vector index");
    };
    let entities_by_layer = |partition: TextPartition| {
        let document = VectorIndexedDocument {
            partition,
            vector: Vec::new(),
        };
        let mut by_layer = [Vec::new(), Vec::new(), Vec::new()];
        for entity_id in 0..256_u64 {
            let layer = deterministic_layer(
                IndexId::new(1).unwrap(),
                IndexGenerationId::new(1).unwrap(),
                &definition,
                IndexEntityId::new(entity_id),
                &document,
            );
            by_layer[usize::from(layer)].push(entity_id);
        }
        let [ground, first, second] = by_layer;
        assert_eq!(ground.len() + first.len() + second.len(), 256);
        (first, second)
    };
    assert_eq!(
        entities_by_layer(TextPartition::Unpartitioned),
        (
            vec![11, 12, 25, 31, 56, 65, 69, 109, 145, 175, 191, 192, 204, 213, 218, 241, 242, 246],
            vec![21, 75, 88]
        )
    );
    assert_eq!(
        entities_by_layer(
            TextPartition::try_tenant_value(bytes::Bytes::from_static(b"acme")).unwrap()
        ),
        (
            vec![
                7, 21, 31, 40, 68, 72, 78, 90, 99, 101, 145, 152, 171, 181, 184, 188, 211, 213,
                218, 224, 240, 246
            ],
            vec![51]
        )
    );
}

#[test]
fn batch_admission_uses_cumulative_last_write_wins_vector_measurement() {
    let limits = SearchIndexBackfillLimits::default().batch();
    let mut accounting = VectorBatchAccounting::new(OperationCounters::default(), limits);
    accounting
        .admit(
            10,
            recording::WriteMeasurement::from_exact_parts(2, 20),
            20,
            1,
            5,
        )
        .unwrap();
    accounting
        .admit(
            10,
            recording::WriteMeasurement::from_exact_parts(2, 14),
            8,
            1,
            5,
        )
        .unwrap();

    let counters = accounting.finish().unwrap();
    assert_eq!(counters.entities, 2);
    assert_eq!(counters.output_operations, 4);
    assert_eq!(counters.output_bytes, 24);
}

/// Returns every row under `prefix` that `transaction` sees, as
/// `key.len() + value.len()` per row.
async fn staged_row_bytes(transaction: &DbTransaction, prefix: Bytes) -> Vec<u64> {
    let mut rows = transaction.scan_prefix(prefix, ..).await.unwrap();
    let mut bytes = Vec::new();
    while let Some(row) = rows.next().await.unwrap() {
        bytes.push(row.key.len().saturating_add(row.value.len()) as u64);
    }
    bytes
}

/// Admission counts the lifecycle rows an entity stages beside its vector
/// writes, and the operation's persisted counters add them up. Pins the
/// counts of each transition against literals and against the rows
/// staging them writes: an applied-state put, a new tenant mapping with
/// its physical-ID watermark, and a reclaimed mapping's delete.
#[tokio::test]
async fn lifecycle_write_measurement_counts_the_rows_it_stages() {
    let scope = DataScope::LegacyUnscoped;
    let db = test_db("vector-lifecycle-write-measurement").await;
    let definition = definition(Some("account_id"));
    let (build_id, index_id, generation) = create_build(&db, scope, &definition, 10).await;
    let operation = read_operation(&db, scope, build_id).await;
    let record = read_index(&db, scope, &definition).await;
    let target = VectorPlanTarget::build(scope, &operation, &record).unwrap();
    let partition = TextPartition::try_tenant_value(Bytes::from_static(b"acme")).unwrap();
    let tenant = VectorTenantPartition::try_from_partition(partition.clone()).unwrap();
    let entity_id = IndexEntityId::new(7);
    let kind = IndexElementKind::Node;

    let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    let physical_index_id =
        crate::index_lifecycle::repository::peek_vector_physical_id(&transaction)
            .await
            .unwrap();
    let handle = target
        .physical::<vector::distance::Euclidean>(physical_index_id)
        .unwrap();
    let measure =
        |applied: AppliedStateTransition<'_>,
         new_mapping: Option<(&TextPartition, VectorPhysicalIndexId)>,
         reclaimed: &[(VectorTenantPartition, ValidatedVectorGenerationHandle)]| {
            lifecycle_write_measurement(&target, kind, entity_id, applied, new_mapping, reclaimed)
                .unwrap()
        };
    assert_eq!(measure(AppliedStateTransition::Absent, None, &[]), (0, 0));
    let applied_key_bytes = 27_u64;
    let applied_put = measure(AppliedStateTransition::Put(&partition), None, &[]);
    let new_mapping = measure(
        AppliedStateTransition::Absent,
        Some((&partition, physical_index_id)),
        &[],
    );
    let reclaimed_tenant = [(tenant.clone(), handle)];
    let reclaimed = measure(AppliedStateTransition::Absent, None, &reclaimed_tenant);
    assert_eq!(applied_put, (1, 65));
    assert_eq!(new_mapping, (2, 113));
    assert_eq!(reclaimed, (1, 50));
    assert_eq!(
        measure(
            AppliedStateTransition::Put(&partition),
            Some((&partition, physical_index_id)),
            &reclaimed_tenant,
        ),
        (4, applied_put.1 + new_mapping.1 + reclaimed.1)
    );

    stage_applied(
        &transaction,
        scope,
        &operation,
        kind,
        entity_id,
        partition.clone(),
    )
    .unwrap();
    let applied_prefix = generation_prefix(scope, RecordKind::AppliedState, index_id, generation);
    assert_eq!(
        staged_row_bytes(&transaction, applied_prefix.clone()).await,
        vec![applied_put.1]
    );
    let watermark_key = IndexKey::Global {
        kind: GlobalKey::VectorPhysicalIdWatermark,
    }
    .to_bytes();
    let allocated = crate::index_lifecycle::repository::stage_vector_partition_mapping(
        &transaction,
        scope,
        index_id,
        generation,
        VectorPhysicalLayout::Partitioned,
        &tenant,
    )
    .await
    .unwrap();
    assert_eq!(allocated, physical_index_id);
    let mapping_prefix = generation_prefix(
        scope,
        RecordKind::VectorPartitionMapping,
        index_id,
        generation,
    );
    let mapping_rows = staged_row_bytes(&transaction, mapping_prefix.clone()).await;
    let watermark = transaction.get(&watermark_key).await.unwrap().unwrap();
    assert_eq!(
        mapping_rows.iter().sum::<u64>() + (watermark_key.len() + watermark.len()) as u64,
        new_mapping.1
    );
    let mut mapping = transaction.scan_prefix(mapping_prefix, ..).await.unwrap();
    let mapping_key = mapping.next().await.unwrap().unwrap().key;
    assert_eq!(mapping_key.len() as u64, reclaimed.1);
    let applied_key = transaction
        .scan_prefix(applied_prefix, ..)
        .await
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap()
        .key;
    assert_eq!(applied_key.len() as u64, applied_key_bytes);
}
