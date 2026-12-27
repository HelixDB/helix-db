//! Vector generation capabilities projected from canonical lifecycle state.
//!
//! The capability types live in the search tree, which checks a generation's
//! facts against a distance kernel but reads no lifecycle state. Every
//! constructor that reads a record state, an Active handle, or an operation's
//! ownership lives here: a handle is projected only from an active canonical
//! record plus a physical vector ID authorized by that record or its checked
//! tenant mapping.

use crate::encoding::keys::scope::DataScope;
use crate::index_lifecycle::{
    ActiveIndexHandle, IndexOperationId, IndexRecordV2, IndexStateV2, PhysicalGeneration,
    ValidatedDynamicIndexDefinition, VectorPhysicalIndexId,
};
use crate::search::vector::distance::{with_distance, Distance};
use crate::search::vector::{
    ValidatedVectorBuildGenerationHandle, ValidatedVectorCleanupAuthority,
    ValidatedVectorGenerationHandle, VectorGenerationParts, VectorGenerationValidationError,
};

impl ValidatedVectorCleanupAuthority {
    /// Projects cleanup authority from the exact aborting or dropping operation.
    pub(crate) fn try_from_cleaning<D: Distance>(
        scope: DataScope,
        record: &IndexRecordV2,
        operation_id: IndexOperationId,
    ) -> Result<Self, VectorGenerationValidationError> {
        let (physical, owner) = match record.state() {
            IndexStateV2::Aborting {
                physical,
                build_operation_id,
            } => (physical, *build_operation_id),
            IndexStateV2::Dropping {
                physical,
                drop_operation_id,
            } => (physical, *drop_operation_id),
            IndexStateV2::Building { .. }
            | IndexStateV2::Active { .. }
            | IndexStateV2::Dropped { .. } => {
                return Err(VectorGenerationValidationError::NotCleaningVectorRecord);
            }
        };
        if owner != operation_id {
            return Err(VectorGenerationValidationError::CleanupOperationMismatch);
        }
        let PhysicalGeneration::Vector {
            generation,
            layout,
            descriptor,
        } = physical
        else {
            return Err(VectorGenerationValidationError::NotCleaningVectorRecord);
        };
        let ValidatedDynamicIndexDefinition::Vector(definition) = record.definition() else {
            return Err(VectorGenerationValidationError::NotCleaningVectorRecord);
        };
        Self::try_from_parts::<D>(VectorGenerationParts {
            scope,
            index_id: record.index_id(),
            generation: *generation,
            record_revision: record.revision(),
            layout: *layout,
            descriptor: *descriptor,
            definition,
        })
    }
}

impl ValidatedVectorBuildGenerationHandle {
    /// Projects one exact hidden generation from canonical durable ownership.
    ///
    /// Unpartitioned records authorize only their embedded physical ID.
    /// Partitioned callers must first obtain the physical ID through the V2
    /// mapping repository in the lifecycle transaction.
    pub(crate) fn try_from_building<D: Distance>(
        scope: DataScope,
        record: &IndexRecordV2,
        operation_id: IndexOperationId,
        physical_index_id: VectorPhysicalIndexId,
    ) -> Result<Self, VectorGenerationValidationError> {
        let IndexStateV2::Building {
            physical:
                PhysicalGeneration::Vector {
                    generation,
                    layout,
                    descriptor,
                },
            build_operation_id,
        } = record.state()
        else {
            return Err(VectorGenerationValidationError::NotBuildingVectorRecord);
        };
        if *build_operation_id != operation_id {
            return Err(VectorGenerationValidationError::BuildOperationMismatch);
        }
        let ValidatedDynamicIndexDefinition::Vector(definition) = record.definition() else {
            return Err(VectorGenerationValidationError::NotBuildingVectorRecord);
        };
        Ok(Self::for_building(
            ValidatedVectorGenerationHandle::try_from_parts::<D>(
                VectorGenerationParts {
                    scope,
                    index_id: record.index_id(),
                    generation: *generation,
                    record_revision: record.revision(),
                    layout: *layout,
                    descriptor: *descriptor,
                    definition,
                },
                physical_index_id,
            )?,
        ))
    }
}

impl ValidatedVectorGenerationHandle {
    /// Projects the currently supported runtime kernel from canonical Active state.
    ///
    /// Cache hydration is metric-agnostic after it has validated the complete
    /// descriptor. This constructor performs the closed metric dispatch once so
    /// the background loader cannot select a kernel independently from the
    /// canonical generation.
    pub(crate) fn try_from_active_current(
        active: &ActiveIndexHandle,
        physical_index_id: VectorPhysicalIndexId,
    ) -> Result<Self, VectorGenerationValidationError> {
        let ActiveIndexHandle::Vector { descriptor, .. } = active else {
            return Err(VectorGenerationValidationError::NotVectorHandle);
        };
        with_distance!(
            descriptor.metric(),
            D => Self::try_from_active::<D>(active, physical_index_id)
        )
    }

    /// Projects a generation capability from canonical active state.
    ///
    /// Unpartitioned records must supply their exact embedded physical ID.
    /// Partitioned callers supply the ID returned by the checked V2 mapping
    /// repository for the requested tenant partition.
    pub(crate) fn try_from_active<D: Distance>(
        active: &ActiveIndexHandle,
        physical_index_id: VectorPhysicalIndexId,
    ) -> Result<Self, VectorGenerationValidationError> {
        let ActiveIndexHandle::Vector {
            scope,
            identity: _,
            index_id,
            generation,
            record_revision,
            definition,
            layout,
            descriptor,
        } = active
        else {
            return Err(VectorGenerationValidationError::NotVectorHandle);
        };
        Self::try_from_parts::<D>(
            VectorGenerationParts {
                scope: *scope,
                index_id: *index_id,
                generation: *generation,
                record_revision: *record_revision,
                layout: *layout,
                descriptor: *descriptor,
                definition,
            },
            physical_index_id,
        )
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/vector/generation.rs"]
mod contract_tests;

#[cfg(test)]
#[path = "../../../tests/unit/vector/generation_authority_pins.rs"]
mod authority_pins;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::VectorIndexDefinition;
    use crate::index_lifecycle::{
        IndexGenerationId, IndexId, IndexRevision, IndexStateTransition,
        VectorGenerationDescriptor, VectorPhysicalLayout,
    };
    use crate::search::vector::distance::{Cosine, Euclidean};
    use crate::search::vector::VectorDistanceMetric;

    fn building_vector() -> (IndexRecordV2, IndexOperationId, VectorPhysicalIndexId) {
        let definition = ValidatedDynamicIndexDefinition::try_from(
            VectorIndexDefinition::new_node(
                "Document",
                "embedding",
                3,
                VectorDistanceMetric::Cosine,
            )
            .unwrap(),
        )
        .unwrap();
        let descriptor = match &definition {
            ValidatedDynamicIndexDefinition::Vector(definition) => {
                VectorGenerationDescriptor::for_definition(definition)
            }
            ValidatedDynamicIndexDefinition::Secondary(_)
            | ValidatedDynamicIndexDefinition::Text(_)
            | ValidatedDynamicIndexDefinition::Substring(_) => unreachable!(),
        };
        let physical_index_id = VectorPhysicalIndexId::new(29).unwrap();
        let operation_id = IndexOperationId::new_v4();
        let record = IndexRecordV2::building(
            IndexId::new(11).unwrap(),
            definition,
            IndexRevision::new(7).unwrap(),
            PhysicalGeneration::Vector {
                generation: IndexGenerationId::new(5).unwrap(),
                layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
                descriptor,
            },
            operation_id,
        )
        .unwrap();
        (record, operation_id, physical_index_id)
    }

    fn active_vector() -> (ActiveIndexHandle, VectorPhysicalIndexId) {
        let (record, _, physical_index_id) = building_vector();
        let record = record.transition(IndexStateTransition::Activate).unwrap();
        (
            ActiveIndexHandle::try_from_record(DataScope::LegacyUnscoped, &record).unwrap(),
            physical_index_id,
        )
    }

    #[test]
    fn active_projection_binds_every_physical_and_cache_identity_component() {
        let (active, physical_index_id) = active_vector();
        let handle =
            ValidatedVectorGenerationHandle::try_from_active::<Cosine>(&active, physical_index_id)
                .unwrap();

        assert_eq!(handle.identity().scope(), DataScope::LegacyUnscoped);
        assert_eq!(handle.identity().index_id(), IndexId::new(11).unwrap());
        assert_eq!(
            handle.identity().generation(),
            IndexGenerationId::new(5).unwrap()
        );
        assert_eq!(handle.physical_index_id(), 29);
        assert_eq!(
            handle.identity().record_revision(),
            active.record_revision()
        );
        assert_eq!(handle.dimension().get(), 3);
        assert!(
            ValidatedVectorGenerationHandle::try_from_active::<Euclidean>(
                &active,
                physical_index_id
            )
            .is_err()
        );
        assert!(matches!(
            ValidatedVectorGenerationHandle::try_from_active::<Cosine>(
                &active,
                VectorPhysicalIndexId::new(30).unwrap()
            ),
            Err(VectorGenerationValidationError::PhysicalIndexMismatch)
        ));
    }

    #[test]
    fn building_projection_requires_exact_operation_and_physical_ownership() {
        let (record, operation_id, physical_index_id) = building_vector();
        let handle = ValidatedVectorBuildGenerationHandle::try_from_building::<Cosine>(
            DataScope::LegacyUnscoped,
            &record,
            operation_id,
            physical_index_id,
        )
        .unwrap();

        assert_eq!(handle.generation().physical_index_id(), 29);
        assert_eq!(
            handle.generation().identity().record_revision(),
            record.revision()
        );
        let _fresh_insert_proof = handle.fresh_insert_proof();

        assert!(matches!(
            ValidatedVectorBuildGenerationHandle::try_from_building::<Cosine>(
                DataScope::LegacyUnscoped,
                &record,
                IndexOperationId::new_v4(),
                physical_index_id,
            ),
            Err(VectorGenerationValidationError::BuildOperationMismatch)
        ));
        assert!(matches!(
            ValidatedVectorBuildGenerationHandle::try_from_building::<Cosine>(
                DataScope::LegacyUnscoped,
                &record,
                operation_id,
                VectorPhysicalIndexId::new(30).unwrap(),
            ),
            Err(VectorGenerationValidationError::PhysicalIndexMismatch)
        ));
        assert!(matches!(
            ValidatedVectorBuildGenerationHandle::try_from_building::<Euclidean>(
                DataScope::LegacyUnscoped,
                &record,
                operation_id,
                physical_index_id,
            ),
            Err(VectorGenerationValidationError::MetricMismatch)
        ));

        let active = record.transition(IndexStateTransition::Activate).unwrap();
        assert!(matches!(
            ValidatedVectorBuildGenerationHandle::try_from_building::<Cosine>(
                DataScope::LegacyUnscoped,
                &active,
                operation_id,
                physical_index_id,
            ),
            Err(VectorGenerationValidationError::NotBuildingVectorRecord)
        ));
    }
}
