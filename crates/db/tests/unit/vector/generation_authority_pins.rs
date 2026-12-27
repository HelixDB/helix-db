//! Pins of the vector generation capabilities lifecycle state authorizes.
//!
//! Each capability is projected from one canonical record state. These pins
//! fix which check refuses first when several fail, the message every refusal
//! carries (callers report it as catalog corruption), and the partitioned
//! cleanup checks, so the constructors can change owner without changing an
//! answer.

use crate::config::VectorIndexDefinition;
use crate::encoding::v2::keys::scope::DataScope;
use crate::index_lifecycle::{
    ActiveIndexHandle, IndexGenerationId, IndexId, IndexOperationId, IndexRecordV2, IndexRevision,
    IndexStateTransition, PhysicalGeneration, ValidatedDynamicIndexDefinition,
    VectorGenerationDescriptor, VectorPhysicalIndexId, VectorPhysicalLayout,
};
use crate::search::vector::distance::{Cosine, Euclidean, Manhattan};
use crate::search::vector::{
    ValidatedVectorBuildGenerationHandle, ValidatedVectorCleanupAuthority,
    ValidatedVectorGenerationHandle, VectorDistanceMetric, VectorGenerationValidationError,
};

const PHYSICAL: u64 = 29;

/// A building vector record of `metric`, unpartitioned on [`PHYSICAL`] or
/// partitioned.
fn building(metric: VectorDistanceMetric, partitioned: bool) -> (IndexRecordV2, IndexOperationId) {
    let definition = VectorIndexDefinition::new_node("Document", "embedding", 3, metric).unwrap();
    let definition = if partitioned {
        definition.with_tenant_property("tenant").unwrap()
    } else {
        definition
    };
    let definition = ValidatedDynamicIndexDefinition::try_from(definition).unwrap();
    let ValidatedDynamicIndexDefinition::Vector(vector) = &definition else {
        panic!("the fixture constructs a vector definition");
    };
    let descriptor = VectorGenerationDescriptor::for_definition(vector);
    let layout = if partitioned {
        VectorPhysicalLayout::Partitioned
    } else {
        VectorPhysicalLayout::Unpartitioned {
            physical_index_id: VectorPhysicalIndexId::new(PHYSICAL).unwrap(),
        }
    };
    let operation_id = IndexOperationId::new_v4();
    let record = IndexRecordV2::building(
        IndexId::new(11).unwrap(),
        definition,
        IndexRevision::new(7).unwrap(),
        PhysicalGeneration::Vector {
            generation: IndexGenerationId::new(5).unwrap(),
            layout,
            descriptor,
        },
        operation_id,
    )
    .unwrap();
    (record, operation_id)
}

/// The Active handle of a Cosine record whose descriptor was replaced by a
/// Euclidean one. Records refuse such a pair; only a handle changed in
/// memory carries it.
fn contradicted_active() -> ActiveIndexHandle {
    let (record, _) = building(VectorDistanceMetric::Cosine, false);
    let active = record.transition(IndexStateTransition::Activate).unwrap();
    let mut handle =
        ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &active).unwrap();
    let euclidean = VectorIndexDefinition::new_node(
        "Document",
        "embedding",
        3,
        VectorDistanceMetric::Euclidean,
    )
    .unwrap();
    let ValidatedDynamicIndexDefinition::Vector(euclidean) =
        ValidatedDynamicIndexDefinition::try_from(euclidean).unwrap()
    else {
        panic!("the fixture constructs a vector definition");
    };
    let ActiveIndexHandle::Vector { descriptor, .. } = &mut handle else {
        panic!("the fixture holds a vector handle");
    };
    *descriptor = VectorGenerationDescriptor::for_definition(&euclidean);
    handle
}

fn physical(id: u64) -> VectorPhysicalIndexId {
    VectorPhysicalIndexId::new(id).unwrap()
}

fn refusal<T>(result: Result<T, VectorGenerationValidationError>) -> String {
    match result {
        Ok(_) => "accepted".to_string(),
        Err(error) => format!("{error:?}: {error}"),
    }
}

/// The message of every refusal a lifecycle state produces.
#[test]
fn lifecycle_refusals_keep_their_messages() {
    let (record, operation_id) = building(VectorDistanceMetric::Cosine, false);
    let active = record.transition(IndexStateTransition::Activate).unwrap();
    let secondary = IndexRecordV2::building(
        IndexId::new(41).unwrap(),
        crate::config::SecondaryIndexDefinition::node_equality("User", "email")
            .unwrap()
            .try_into()
            .unwrap(),
        IndexRevision::initial(),
        PhysicalGeneration::Secondary {
            generation: IndexGenerationId::initial(),
        },
        IndexOperationId::new_v4(),
    )
    .unwrap()
    .transition(IndexStateTransition::Activate)
    .unwrap();
    let secondary_handle =
        ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &secondary).unwrap();
    assert_eq!(
        refusal(ValidatedVectorGenerationHandle::try_from_active_current(
            &secondary_handle,
            physical(PHYSICAL),
        )),
        "NotVectorHandle: active index handle does not describe a vector generation"
    );
    assert_eq!(
        refusal(ValidatedVectorBuildGenerationHandle::try_from_building::<
            Cosine,
        >(
            DataScope::LegacyUnscoped,
            &active,
            operation_id,
            physical(PHYSICAL),
        )),
        "NotBuildingVectorRecord: canonical index record is not a building vector generation"
    );
    assert_eq!(
        refusal(
            ValidatedVectorCleanupAuthority::try_from_cleaning::<Cosine>(
                DataScope::LegacyUnscoped,
                &active,
                operation_id,
            )
        ),
        "NotCleaningVectorRecord: canonical index record is not cleaning a vector generation"
    );
    assert_eq!(
        refusal(ValidatedVectorBuildGenerationHandle::try_from_building::<
            Cosine,
        >(
            DataScope::LegacyUnscoped,
            &record,
            IndexOperationId::new_v4(),
            physical(PHYSICAL),
        )),
        "BuildOperationMismatch: vector build operation does not own the canonical generation"
    );
    let aborting = record.transition(IndexStateTransition::BeginAbort).unwrap();
    assert_eq!(
        refusal(
            ValidatedVectorCleanupAuthority::try_from_cleaning::<Cosine>(
                DataScope::LegacyUnscoped,
                &aborting,
                IndexOperationId::new_v4(),
            )
        ),
        "CleanupOperationMismatch: vector cleanup operation does not own the canonical generation"
    );
    assert_eq!(
        refusal(ValidatedVectorBuildGenerationHandle::try_from_building::<
            Cosine,
        >(
            DataScope::LegacyUnscoped,
            &record,
            operation_id,
            physical(30),
        )),
        "PhysicalIndexMismatch: physical vector ID does not match the active generation"
    );
    assert_eq!(
        refusal(ValidatedVectorBuildGenerationHandle::try_from_building::<
            Euclidean,
        >(
            DataScope::LegacyUnscoped,
            &record,
            operation_id,
            physical(PHYSICAL),
        )),
        "MetricMismatch: vector generation semantics do not match the runtime distance kernel"
    );
    assert_eq!(
        refusal(ValidatedVectorGenerationHandle::try_from_active::<Cosine>(
            &contradicted_active(),
            physical(PHYSICAL),
        )),
        "DescriptorMismatch: vector generation descriptor does not match its canonical definition"
    );
}

/// When several checks fail, the state is checked first, then the
/// operation, then the physical id, then the descriptor, then the kernel.
#[test]
fn lifecycle_checks_refuse_in_order() {
    let (record, operation_id) = building(VectorDistanceMetric::Cosine, false);
    let other_operation = IndexOperationId::new_v4();
    let active = record.transition(IndexStateTransition::Activate).unwrap();
    let aborting = record.transition(IndexStateTransition::BeginAbort).unwrap();

    // State before operation, for both build and cleanup.
    assert!(matches!(
        ValidatedVectorBuildGenerationHandle::try_from_building::<Euclidean>(
            DataScope::LegacyUnscoped,
            &active,
            other_operation,
            physical(30),
        ),
        Err(VectorGenerationValidationError::NotBuildingVectorRecord)
    ));
    assert!(matches!(
        ValidatedVectorCleanupAuthority::try_from_cleaning::<Euclidean>(
            DataScope::LegacyUnscoped,
            &record,
            other_operation,
        ),
        Err(VectorGenerationValidationError::NotCleaningVectorRecord)
    ));
    // Operation before physical id and kernel.
    assert!(matches!(
        ValidatedVectorBuildGenerationHandle::try_from_building::<Euclidean>(
            DataScope::LegacyUnscoped,
            &record,
            other_operation,
            physical(30),
        ),
        Err(VectorGenerationValidationError::BuildOperationMismatch)
    ));
    assert!(matches!(
        ValidatedVectorCleanupAuthority::try_from_cleaning::<Euclidean>(
            DataScope::LegacyUnscoped,
            &aborting,
            other_operation,
        ),
        Err(VectorGenerationValidationError::CleanupOperationMismatch)
    ));
    // Physical id before kernel.
    assert!(matches!(
        ValidatedVectorBuildGenerationHandle::try_from_building::<Euclidean>(
            DataScope::LegacyUnscoped,
            &record,
            operation_id,
            physical(30),
        ),
        Err(VectorGenerationValidationError::PhysicalIndexMismatch)
    ));
    let active_handle =
        ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &active).unwrap();
    assert!(matches!(
        ValidatedVectorGenerationHandle::try_from_active::<Euclidean>(&active_handle, physical(30)),
        Err(VectorGenerationValidationError::PhysicalIndexMismatch)
    ));
    // Physical id before descriptor, descriptor before kernel.
    let contradicted = contradicted_active();
    assert!(matches!(
        ValidatedVectorGenerationHandle::try_from_active::<Manhattan>(&contradicted, physical(30)),
        Err(VectorGenerationValidationError::PhysicalIndexMismatch)
    ));
    assert!(matches!(
        ValidatedVectorGenerationHandle::try_from_active::<Manhattan>(
            &contradicted,
            physical(PHYSICAL)
        ),
        Err(VectorGenerationValidationError::DescriptorMismatch)
    ));
    // The Active dispatch follows the descriptor's metric, so the
    // contradicted handle is still refused for its descriptor.
    assert!(matches!(
        ValidatedVectorGenerationHandle::try_from_active_current(&contradicted, physical(PHYSICAL)),
        Err(VectorGenerationValidationError::DescriptorMismatch)
    ));
}

/// Cleanup authority over a generation: what it checks itself, and what each
/// projected namespace adds.
#[test]
fn cleanup_authority_checks_its_generation_and_each_namespace() {
    for partitioned in [false, true] {
        let (record, operation_id) = building(VectorDistanceMetric::Cosine, partitioned);
        let aborting = record.transition(IndexStateTransition::BeginAbort).unwrap();
        assert!(
            matches!(
                ValidatedVectorCleanupAuthority::try_from_cleaning::<Euclidean>(
                    DataScope::LegacyUnscoped,
                    &aborting,
                    operation_id,
                ),
                Err(VectorGenerationValidationError::MetricMismatch)
            ),
            "partitioned: {partitioned}"
        );
        let authority = ValidatedVectorCleanupAuthority::try_from_cleaning::<Cosine>(
            DataScope::LegacyUnscoped,
            &aborting,
            operation_id,
        )
        .unwrap();
        assert!(matches!(
            authority.physical_generation::<Euclidean>(physical(PHYSICAL)),
            Err(VectorGenerationValidationError::MetricMismatch)
        ));
        let handle = authority
            .physical_generation::<Cosine>(physical(PHYSICAL))
            .unwrap();
        assert_eq!(handle.physical_name(), "v2-vector-11-5-29");
        assert_eq!(
            handle.identity().record_revision(),
            IndexRevision::new(8).unwrap()
        );
        assert_eq!(
            refusal(authority.physical_generation::<Cosine>(physical(30))),
            if partitioned {
                "accepted".to_string()
            } else {
                "PhysicalIndexMismatch: physical vector ID does not match the active generation"
                    .to_string()
            }
        );
    }
}
