//! Contracts of the vector driver's typed lifecycle rows.
//!
//! Every typed work-row decoder fails closed on rows it does not own, and the
//! batch accounting fails closed on states normal lifecycle construction
//! cannot reach.

use bytes::Bytes;
use slatedb::IsolationLevel;

use super::super::planner::{
    lifecycle_write_measurement, AppliedStateTransition, VectorBatchAccounting, VectorPlanTarget,
};
use super::super::test_support::{
    create_build, definition, properties, put_source, read_index, source_cursor, source_key,
    test_db,
};
use super::super::*;
use super::{
    applied_key, cursor_suffix, decode_applied, decode_delta, decode_mapping, load_applied,
    scoped_index_key,
};
use crate::config::SearchIndexBackfillLimits;
use crate::encoding::v2::keys::{IndexEntity, IndexEntityStateKey, ScopedKey};
use crate::encoding::v2::values::{
    encode_applied_state, encode_build_delta, encode_partition_mapping,
};
use crate::error::HelixDbError;
use crate::index_lifecycle::work::{
    AppliedEntityStateValue, AppliedFamilyState, CoalescedBuildDeltaValue, VectorTenantPartition,
};
use crate::index_lifecycle::{
    IndexCursor, IndexElementKind, IndexEntityId, IndexId, IndexStateV2, OperationCounters,
    TextPartition, VectorPhysicalIndexId,
};
use crate::search::vector::VectorBuildSessionStats;
use crate::transaction::recording;

/// Drives every typed vector work-row decoder through wrong-key,
/// wrong-value, and key/value-ownership failures and covers helper states
/// that normal lifecycle construction makes unreachable.
#[tokio::test]
async fn typed_row_decoders_and_batch_accounting_fail_closed() {
    let db = test_db("vector-driver-row-boundaries").await;
    let scope = DataScope::LegacyUnscoped;
    let definition = definition(None);
    put_source(&db, scope, 0, &properties([1.0, 2.0, 3.0], None)).await;
    let (operation_id, index_id, generation) = create_build(&db, scope, &definition, 0).await;
    let operation = crate::index_lifecycle::outbox::read_operation(&db, scope, operation_id)
        .await
        .unwrap()
        .expect("build operation exists");
    let entity = IndexEntity {
        kind: IndexElementKind::Node,
        id: IndexEntityId::new(0),
    };
    let other_entity = IndexEntity {
        kind: IndexElementKind::Node,
        id: IndexEntityId::new(1),
    };
    let delta_key = scoped_index_key(
        scope,
        ScopedKey::BuildDelta(IndexEntityStateKey {
            index_id,
            generation,
            entity,
        }),
    );
    let applied_key = applied_key(
        scope,
        index_id,
        generation,
        IndexElementKind::Node,
        IndexEntityId::new(0),
    );
    let delta_value = CoalescedBuildDeltaValue {
        index_id,
        generation,
        entity_kind: entity.kind,
        entity_id: entity.id,
        state: crate::index_lifecycle::work::CoalescedBuildDeltaState::Marker,
    };
    let applied_value = AppliedEntityStateValue {
        index_id,
        generation,
        entity_kind: entity.kind,
        entity_id: entity.id,
        state: AppliedFamilyState::Vector(Some(TextPartition::Unpartitioned)),
    };
    let encoded_delta = encode_build_delta(&delta_value);
    let encoded_applied = encode_applied_state(&applied_value.clone());

    assert!(matches!(
        decode_delta(scope, &applied_key, &encoded_delta),
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason.contains("another key kind")
    ));
    assert!(matches!(
        decode_delta(scope, &delta_key, &encoded_applied),
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason.contains("another value kind")
    ));
    let mismatched_delta = encode_build_delta(&CoalescedBuildDeltaValue {
        entity_id: other_entity.id,
        ..delta_value
    });
    assert!(matches!(
        decode_delta(scope, &delta_key, &mismatched_delta),
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason.contains("key/value mismatch")
    ));

    assert!(matches!(
        decode_applied(scope, &delta_key, &encoded_applied),
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason.contains("another key kind")
    ));
    assert!(matches!(
        decode_applied(scope, &applied_key, &encoded_delta),
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason.contains("another value kind")
    ));
    let mismatched_applied = encode_applied_state(&AppliedEntityStateValue {
        entity_id: other_entity.id,
        ..applied_value.clone()
    });
    assert!(matches!(
        decode_applied(scope, &applied_key, &mismatched_applied),
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason.contains("key/value mismatch")
    ));

    let tenant = VectorTenantPartition::try_new(Bytes::from_static(b"tenant")).unwrap();
    let mapping_key = scoped_index_key(
        scope,
        ScopedKey::VectorPartitionMapping(crate::encoding::v2::keys::VectorPartitionMappingKey {
            index_id,
            generation,
            partition: tenant.fingerprint(),
        }),
    );
    let mapping_value = crate::index_lifecycle::work::VectorPartitionMappingValue {
        index_id,
        generation,
        partition: tenant.clone(),
        physical_index_id: VectorPhysicalIndexId::initial(),
    };
    let encoded_mapping = encode_partition_mapping(&mapping_value.clone());
    assert!(matches!(
        decode_mapping(scope, &delta_key, &encoded_mapping, &operation),
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason.contains("another key kind")
    ));
    assert!(matches!(
        decode_mapping(scope, &mapping_key, &encoded_delta, &operation),
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason.contains("another value kind")
    ));
    let mismatched_mapping =
        encode_partition_mapping(&crate::index_lifecycle::work::VectorPartitionMappingValue {
            index_id: IndexId::new(index_id.get() + 1).unwrap(),
            ..mapping_value
        });
    assert!(matches!(
        decode_mapping(scope, &mapping_key, &mismatched_mapping, &operation),
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason.contains("ownership mismatch")
    ));

    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    transaction
        .put(applied_key.clone(), mismatched_applied)
        .unwrap();
    assert!(matches!(
        load_applied(
            &transaction,
            scope,
            index_id,
            generation,
            entity.kind,
            entity.id,
        )
        .await,
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason.contains("key/value mismatch")
    ));
    transaction
        .put(
            applied_key.clone(),
            encode_applied_state(&AppliedEntityStateValue {
                state: AppliedFamilyState::Secondary(None),
                ..applied_value
            }),
        )
        .unwrap();
    assert!(matches!(
        load_applied(
            &transaction,
            scope,
            index_id,
            generation,
            entity.kind,
            entity.id,
        )
        .await,
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason.contains("another applied family")
    ));
    transaction.delete(&applied_key).unwrap();
    assert!(load_applied(
        &transaction,
        scope,
        index_id,
        generation,
        entity.kind,
        entity.id,
    )
    .await
    .unwrap()
    .is_none());
    assert!(!generation_has_rows(
        &transaction,
        scope,
        RecordKind::VectorPartitionMapping,
        index_id,
        generation,
    )
    .await
    .unwrap());
    transaction
        .put(delta_key.clone(), encoded_delta.clone())
        .unwrap();
    assert!(generation_has_rows(
        &transaction,
        scope,
        RecordKind::BuildDelta,
        index_id,
        generation,
    )
    .await
    .unwrap());

    let prefix = crate::index_lifecycle::secondary::source_prefix(scope, IndexElementKind::Node);
    assert_eq!(cursor_suffix(&prefix, None).unwrap(), None);
    assert_eq!(
        cursor_suffix(&prefix, Some(&source_cursor(scope, 0))).unwrap(),
        Some(source_key(scope, 0).slice(prefix.len()..))
    );
    assert!(cursor_suffix(
        &prefix,
        Some(&IndexCursor::try_new(Bytes::from_static(b"outside")).unwrap()),
    )
    .is_err());

    assert!(load_operation_index(&transaction, scope, &operation)
        .await
        .is_ok());
    assert!(matches!(
        load_operation_index(
            &transaction,
            DataScope::Tenant(
                crate::encoding::v2::keys::scope::TenantId::from_u128(1)
            ),
            &operation,
        )
        .await,
        Err(HelixDbError::IndexCatalogCorruption(reason))
            if reason.contains("no canonical index")
    ));

    let limits = SearchIndexBackfillLimits::default().batch();
    let mut accounting = VectorBatchAccounting::new(
        OperationCounters {
            entities: u64::MAX,
            ..OperationCounters::default()
        },
        limits,
    );
    accounting
        .admit(1, recording::WriteMeasurement::zero(), 0, 1, 1)
        .unwrap();
    assert!(accounting.finish().is_err());

    let mut planning_accounting = VectorBatchAccounting::new(OperationCounters::default(), limits);
    planning_accounting.record_planning();
    planning_accounting
        .admit(1, recording::WriteMeasurement::zero(), 30, 0, 0)
        .unwrap();
    let planning = planning_accounting.planning_usage(VectorBuildSessionStats::default());
    assert_eq!(planning.planning_executions, 1);
    assert_eq!(planning.planned_writes, 0);
    assert_eq!(planning.replay_executions, 0);

    let record = read_index(&db, scope, &definition).await;
    let target = VectorPlanTarget::build(scope, &operation, &record).unwrap();
    assert!(
        lifecycle_write_measurement(
            &target,
            entity.kind,
            entity.id,
            AppliedStateTransition::Put(&TextPartition::Unpartitioned),
            Some((
                &TextPartition::Unpartitioned,
                VectorPhysicalIndexId::initial()
            )),
            &[],
        )
        .is_err(),
        "only a tenant partition owns a mapping"
    );
    assert!(matches!(record.state(), IndexStateV2::Building { .. }));
    drop(transaction);
    db.close().await.expect("vector test database closes");
}
