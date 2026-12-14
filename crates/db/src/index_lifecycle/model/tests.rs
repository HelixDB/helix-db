use super::*;

fn secondary_definition() -> ValidatedDynamicIndexDefinition {
    SecondaryIndexDefinition::node_equality("User", "email")
        .unwrap()
        .try_into()
        .unwrap()
}

fn building_record() -> IndexRecordV2 {
    IndexRecordV2::building(
        IndexId::initial(),
        secondary_definition(),
        IndexRevision::initial(),
        PhysicalGeneration::Secondary {
            generation: IndexGenerationId::initial(),
        },
        IndexOperationId::from_bytes([1; 16]).unwrap(),
    )
    .unwrap()
}

#[test]
fn identifiers_reject_zero_nil_and_checked_exhaustion() {
    assert!(matches!(
        IndexId::new(0),
        Err(IndexV2ModelError::ZeroIdentifier { .. })
    ));
    assert!(matches!(
        IndexRevision::new(u64::MAX).unwrap().checked_next(),
        Err(IndexV2ModelError::IdentifierExhausted { .. })
    ));
    assert!(matches!(
        IndexOperationId::from_bytes([0; 16]),
        Err(IndexV2ModelError::NilUuid { .. })
    ));
}

#[test]
fn components_enforce_non_empty_and_frozen_byte_bound() {
    assert!(matches!(
        IndexComponent::try_new("label", ""),
        Err(IndexV2ModelError::EmptyComponent { .. })
    ));
    assert!(IndexComponent::try_new("label", "x".repeat(INDEX_COMPONENT_MAX_LEN)).is_ok());
    assert!(matches!(
        IndexComponent::try_new("label", "x".repeat(INDEX_COMPONENT_MAX_LEN + 1)),
        Err(IndexV2ModelError::OversizedComponent { .. })
    ));
}

#[test]
fn vector_validation_rejects_instead_of_clamping() {
    let error = ValidatedVectorIndexDefinition::try_new(
        IndexElementKind::Node,
        "Doc",
        "embedding",
        None::<String>,
        3,
        VectorDistanceMetric::Cosine,
        16,
        32,
        200,
        0.36,
        SIMHASH_BITS as u32 + 1,
        0.8,
        true,
        0.1,
    )
    .unwrap_err();
    assert!(matches!(
        error,
        IndexV2ModelError::InvalidVectorSetting {
            field: "simhash_threshold",
            ..
        }
    ));
}

/// Proves every runtime `usize` field that can exceed the V2 `u32` domain
/// fails before a canonical definition is constructed.
#[cfg(target_pointer_width = "64")]
#[test]
fn runtime_vector_projection_rejects_every_reachable_u32_overflow() {
    let overflow = u32::MAX as usize + 1;
    let definition =
        VectorIndexDefinition::new_node("Doc", "embedding", overflow, VectorDistanceMetric::Cosine)
            .unwrap();
    assert_eq!(
        ValidatedVectorIndexDefinition::try_from_runtime(&definition),
        Err(IndexV2ModelError::VectorSettingOverflow { field: "dimension" })
    );

    let definition =
        VectorIndexDefinition::new_node("Doc", "embedding", 3, VectorDistanceMetric::Cosine)
            .unwrap()
            .with_m0(overflow)
            .unwrap();
    assert_eq!(
        ValidatedVectorIndexDefinition::try_from_runtime(&definition),
        Err(IndexV2ModelError::VectorSettingOverflow { field: "m0" })
    );

    let definition =
        VectorIndexDefinition::new_node("Doc", "embedding", 3, VectorDistanceMetric::Cosine)
            .unwrap()
            .with_ef_construction(overflow)
            .unwrap();
    assert_eq!(
        ValidatedVectorIndexDefinition::try_from_runtime(&definition),
        Err(IndexV2ModelError::VectorSettingOverflow {
            field: "ef_construction"
        })
    );

    let definition =
        VectorIndexDefinition::new_node("Doc", "embedding", 3, VectorDistanceMetric::Cosine)
            .unwrap()
            .with_m0(overflow)
            .unwrap()
            .with_ef_construction(overflow)
            .unwrap()
            .with_m(overflow)
            .unwrap();
    assert_eq!(
        ValidatedVectorIndexDefinition::try_from_runtime(&definition),
        Err(IndexV2ModelError::VectorSettingOverflow { field: "m" })
    );
}

#[test]
fn vector_descriptor_only_accepts_metric_specific_score_and_norm_tuple() {
    assert!(VectorGenerationDescriptor::try_new_with_routing(
        3,
        VectorDistanceMetric::Cosine,
        ActiveVectorCodecV2::F32V1,
        VectorScoreSemanticV2::CosineHalfF32V1,
        CosineNormPolicyV2::RejectZeroScaledL2V1,
        VectorRoutingLayoutV2::SimHashDirectoryV1,
    )
    .is_ok());
    assert!(matches!(
        VectorGenerationDescriptor::try_new_with_routing(
            3,
            VectorDistanceMetric::Cosine,
            ActiveVectorCodecV2::F32V1,
            VectorScoreSemanticV2::CosineHalfF32V1,
            CosineNormPolicyV2::NotApplicable,
            VectorRoutingLayoutV2::SimHashDirectoryV1,
        ),
        Err(IndexV2ModelError::VectorDescriptorMismatch)
    ));

    let definition = ValidatedVectorIndexDefinition::try_new(
        IndexElementKind::Node,
        "Doc",
        "embedding",
        None::<String>,
        3,
        VectorDistanceMetric::Cosine,
        16,
        32,
        64,
        0.5,
        4,
        0.75,
        false,
        0.25,
    )
    .unwrap();
    let current = VectorGenerationDescriptor::for_definition(&definition);
    let legacy = VectorGenerationDescriptor::legacy_for_definition(&definition);

    assert_eq!(
        current.routing_layout(),
        VectorRoutingLayoutV2::SimHashDirectoryV1
    );
    assert_eq!(legacy.routing_layout(), VectorRoutingLayoutV2::LegacyHnsw);
    assert!(current.matches_definition(&definition));
    assert!(legacy.matches_definition(&definition));
}

#[test]
fn active_legacy_vector_directory_publication_changes_only_routing_and_revision() {
    let definition = ValidatedVectorIndexDefinition::try_new(
        IndexElementKind::Node,
        "Doc",
        "embedding",
        None::<String>,
        3,
        VectorDistanceMetric::Cosine,
        16,
        32,
        64,
        0.5,
        4,
        0.75,
        false,
        0.25,
    )
    .unwrap();
    let index_id = IndexId::new(7).unwrap();
    let generation = IndexGenerationId::new(11).unwrap();
    let physical_index_id = VectorPhysicalIndexId::new(13).unwrap();
    let operation_id = IndexOperationId::from_bytes([17; 16]).unwrap();
    let active = IndexRecordV2::building(
        index_id,
        ValidatedDynamicIndexDefinition::Vector(definition.clone()),
        IndexRevision::initial(),
        PhysicalGeneration::Vector {
            generation,
            layout: VectorPhysicalLayout::Unpartitioned { physical_index_id },
            descriptor: VectorGenerationDescriptor::legacy_for_definition(&definition),
        },
        operation_id,
    )
    .unwrap()
    .transition(IndexStateTransition::Activate)
    .unwrap();

    let published = active
        .transition(IndexStateTransition::PublishSimHashDirectoryV1)
        .unwrap();
    assert_eq!(published.index_id(), index_id);
    assert_eq!(published.definition(), active.definition());
    assert_eq!(
        published.revision(),
        active.revision().checked_next().unwrap()
    );
    let IndexStateV2::Active {
        physical:
            PhysicalGeneration::Vector {
                generation: published_generation,
                layout:
                    VectorPhysicalLayout::Unpartitioned {
                        physical_index_id: published_physical_index_id,
                    },
                descriptor,
            },
        completed_build_operation_id,
    } = published.state()
    else {
        panic!("published vector remains active and unpartitioned")
    };
    assert_eq!(*published_generation, generation);
    assert_eq!(*published_physical_index_id, physical_index_id);
    assert_eq!(*completed_build_operation_id, operation_id);
    assert_eq!(
        descriptor.routing_layout(),
        VectorRoutingLayoutV2::SimHashDirectoryV1
    );
    assert!(matches!(
        published.transition(IndexStateTransition::PublishSimHashDirectoryV1),
        Err(IndexV2ModelError::IllegalStateTransition { .. })
    ));
}

#[test]
fn vector_layout_must_match_the_validated_tenant_partition_setting() {
    let definition = |tenant_property: Option<&str>| {
        ValidatedVectorIndexDefinition::try_new(
            IndexElementKind::Node,
            "Doc",
            "embedding",
            tenant_property,
            3,
            VectorDistanceMetric::Cosine,
            16,
            32,
            64,
            0.5,
            4,
            0.75,
            false,
            0.25,
        )
        .unwrap()
    };
    let unpartitioned = definition(None);
    let partitioned = definition(Some("tenant_id"));
    let physical =
        |definition: &ValidatedVectorIndexDefinition, layout| PhysicalGeneration::Vector {
            generation: IndexGenerationId::initial(),
            layout,
            descriptor: VectorGenerationDescriptor::for_definition(definition),
        };
    let record = |definition: ValidatedVectorIndexDefinition, physical| {
        IndexRecordV2::building(
            IndexId::initial(),
            ValidatedDynamicIndexDefinition::Vector(definition),
            IndexRevision::initial(),
            physical,
            IndexOperationId::from_bytes([9; 16]).unwrap(),
        )
    };

    assert!(record(
        unpartitioned.clone(),
        physical(&unpartitioned, VectorPhysicalLayout::Partitioned),
    )
    .is_err_and(|error| error == IndexV2ModelError::VectorLayoutMismatch));
    assert!(record(
        partitioned.clone(),
        physical(
            &partitioned,
            VectorPhysicalLayout::Unpartitioned {
                physical_index_id: VectorPhysicalIndexId::initial(),
            },
        ),
    )
    .is_err_and(|error| error == IndexV2ModelError::VectorLayoutMismatch));
    assert!(record(
        unpartitioned.clone(),
        physical(
            &unpartitioned,
            VectorPhysicalLayout::Unpartitioned {
                physical_index_id: VectorPhysicalIndexId::initial(),
            },
        ),
    )
    .is_ok());
    assert!(record(
        partitioned.clone(),
        physical(&partitioned, VectorPhysicalLayout::Partitioned),
    )
    .is_ok());
}

#[test]
fn every_legal_state_transition_is_exhaustive_and_revisioned() {
    let building = building_record();
    let active = building.transition(IndexStateTransition::Activate).unwrap();
    let dropping = active
        .transition(IndexStateTransition::BeginDrop {
            drop_operation_id: IndexOperationId::from_bytes([2; 16]).unwrap(),
        })
        .unwrap();
    let dropped = dropping
        .transition(IndexStateTransition::CompleteDrop)
        .unwrap();
    let recreated = dropped
        .transition(IndexStateTransition::Recreate {
            physical: PhysicalGeneration::Secondary {
                generation: IndexGenerationId::new(2).unwrap(),
            },
            build_operation_id: IndexOperationId::from_bytes([3; 16]).unwrap(),
        })
        .unwrap();
    assert!(matches!(recreated.state(), IndexStateV2::Building { .. }));
    assert_eq!(recreated.revision().get(), 5);

    let aborting = building
        .transition(IndexStateTransition::BeginAbort)
        .unwrap();
    let aborted = aborting
        .transition(IndexStateTransition::CompleteAbort)
        .unwrap();
    assert!(matches!(aborted.state(), IndexStateV2::Dropped { .. }));
}

#[test]
fn a_recreated_index_builds_a_later_generation_and_never_an_earlier_one() {
    let building = building_record();
    assert!(matches!(
        building.transition(IndexStateTransition::CompleteDrop),
        Err(IndexV2ModelError::IllegalStateTransition { .. })
    ));
    let dropped = building
        .transition(IndexStateTransition::BeginAbort)
        .unwrap()
        .transition(IndexStateTransition::CompleteAbort)
        .unwrap();
    let IndexStateV2::Dropped {
        last_generation, ..
    } = dropped.state()
    else {
        panic!("an aborted build is dropped");
    };
    let last = last_generation.get();
    let recreate = |generation: u64| {
        dropped.transition(IndexStateTransition::Recreate {
            physical: PhysicalGeneration::Secondary {
                generation: IndexGenerationId::new(generation).unwrap(),
            },
            build_operation_id: IndexOperationId::from_bytes([4; 16]).unwrap(),
        })
    };
    // The last generation's rows may still be stored, so it is never
    // built again; nor is any before it.
    for generation in 1..=last {
        assert!(
            matches!(
                recreate(generation),
                Err(IndexV2ModelError::IllegalStateTransition { .. })
            ),
            "generation {generation}"
        );
    }
    // The next is, and so is a later one: a recreated index skips the
    // generations a dropped-generation entry names.
    for generation in [last + 1, last + 2, last + 9] {
        let recreated = recreate(generation).unwrap();
        let IndexStateV2::Building { physical, .. } = recreated.state() else {
            panic!("a recreated index is building");
        };
        assert_eq!(physical.generation().get(), generation);
    }
}

#[test]
fn substring_definitions_ride_the_text_physical_lifecycle() {
    let property = ValidatedSubstringIndexDefinition::property(
        IndexElementKind::Edge,
        "CALLS",
        "body",
        gram::Scheme::V1,
    )
    .unwrap();
    assert_eq!(
        property.identity(),
        IndexIdentity::new(
            IndexIdentityFamily::Substring,
            IndexElementKind::Edge,
            IndexComponent::try_new("label", "CALLS").unwrap(),
            IndexComponent::try_new("property", "body").unwrap(),
        )
    );
    assert_eq!(
        property.source(),
        &SubstringSource::Property(IndexComponent::try_new("property", "body").unwrap())
    );
    assert_eq!(property.scheme(), gram::Scheme::V1);
    assert_eq!(property.label().as_str(), "CALLS");
    assert_eq!(property.element_kind(), IndexElementKind::Edge);
    assert!(matches!(
        ValidatedSubstringIndexDefinition::property(
            IndexElementKind::Node,
            "",
            "body",
            gram::Scheme::V1
        ),
        Err(IndexV2ModelError::EmptyComponent { kind: "label" })
    ));
    assert!(matches!(
        ValidatedSubstringIndexDefinition::property(
            IndexElementKind::Node,
            "Doc",
            "",
            gram::Scheme::V1
        ),
        Err(IndexV2ModelError::EmptyComponent { kind: "property" })
    ));
    assert_eq!(
        ValidatedSubstringIndexDefinition::try_new(
            IndexElementKind::Node,
            "Doc",
            SubstringSource::Property(
                IndexComponent::try_new("property", ALL_STRINGS_PROPERTY).unwrap()
            ),
            gram::Scheme::V1,
        ),
        Err(IndexV2ModelError::ReservedSubstringProperty)
    );

    let dynamic = ValidatedDynamicIndexDefinition::Substring(property);
    assert_eq!(dynamic.family(), IndexDefinitionFamily::Text);
    let operation_id = IndexOperationId::from_bytes([4; 16]).unwrap();
    assert!(IndexRecordV2::building(
        IndexId::initial(),
        dynamic.clone(),
        IndexRevision::initial(),
        PhysicalGeneration::Text {
            generation: IndexGenerationId::initial(),
        },
        operation_id,
    )
    .is_ok());
    assert_eq!(
        IndexRecordV2::building(
            IndexId::initial(),
            dynamic,
            IndexRevision::initial(),
            PhysicalGeneration::Secondary {
                generation: IndexGenerationId::initial(),
            },
            operation_id,
        )
        .unwrap_err(),
        IndexV2ModelError::PhysicalDefinitionMismatch
    );
}

#[test]
fn model_projection_and_validation_boundaries_are_exhaustive() {
    let component = IndexComponent::try_new("label", "User").unwrap();
    assert_eq!(component.to_string(), "User");

    let vector = |dimension, m, m0, ef_construction, ml, sampling_ratio, failure| {
        ValidatedVectorIndexDefinition::try_new(
            IndexElementKind::Node,
            "Doc",
            "embedding",
            None::<String>,
            dimension,
            VectorDistanceMetric::Cosine,
            m,
            m0,
            ef_construction,
            ml,
            4,
            sampling_ratio,
            true,
            failure,
        )
    };
    for result in [
        vector(0, 16, 32, 64, 0.5, 0.75, 0.25),
        vector(3, 0, 32, 64, 0.5, 0.75, 0.25),
        vector(3, 16, 0, 64, 0.5, 0.75, 0.25),
        vector(3, 16, 32, 0, 0.5, 0.75, 0.25),
        vector(3, 16, 32, 64, 0.0, 0.75, 0.25),
        vector(3, 16, 32, 64, 0.5, f32::NAN, 0.25),
        vector(3, 16, 32, 64, 0.5, 0.75, 1.0),
    ] {
        assert!(matches!(
            result,
            Err(IndexV2ModelError::InvalidVectorSetting { .. })
        ));
    }
    assert!(matches!(
        VectorGenerationDescriptor::try_new_with_routing(
            0,
            VectorDistanceMetric::Cosine,
            ActiveVectorCodecV2::F32V1,
            VectorScoreSemanticV2::CosineHalfF32V1,
            CosineNormPolicyV2::RejectZeroScaledL2V1,
            VectorRoutingLayoutV2::SimHashDirectoryV1,
        ),
        Err(IndexV2ModelError::InvalidVectorSetting { .. })
    ));

    assert_eq!(
        VectorPhysicalLayout::Unpartitioned {
            physical_index_id: VectorPhysicalIndexId::initial(),
        }
        .physical_index_id(),
        Some(VectorPhysicalIndexId::initial())
    );
    assert_eq!(VectorPhysicalLayout::Partitioned.physical_index_id(), None);

    let building = building_record();
    let active = building.transition(IndexStateTransition::Activate).unwrap();
    assert_eq!(active.state().name(), "active");
    for transition in [
        IndexStateTransition::Activate,
        IndexStateTransition::BeginAbort,
        IndexStateTransition::CompleteAbort,
        IndexStateTransition::BeginDrop {
            drop_operation_id: IndexOperationId::from_bytes([7; 16]).unwrap(),
        },
        IndexStateTransition::CompleteDrop,
        IndexStateTransition::Recreate {
            physical: PhysicalGeneration::Secondary {
                generation: IndexGenerationId::new(2).unwrap(),
            },
            build_operation_id: IndexOperationId::from_bytes([8; 16]).unwrap(),
        },
    ] {
        assert!(!transition.name().is_empty());
    }

    let definition = secondary_definition();
    let mismatched_identity = IndexIdentity::new(
        IndexIdentityFamily::SecondaryRange,
        IndexElementKind::Node,
        IndexComponent::try_new("label", "User").unwrap(),
        IndexComponent::try_new("property", "email").unwrap(),
    );
    assert!(matches!(
        IndexRecordV2::try_new(
            IndexId::initial(),
            mismatched_identity,
            definition.clone(),
            IndexRevision::initial(),
            building.state().clone(),
        ),
        Err(IndexV2ModelError::IdentityDefinitionMismatch)
    ));
    assert!(matches!(
        IndexRecordV2::try_new(
            IndexId::initial(),
            definition.identity(),
            definition,
            IndexRevision::initial(),
            IndexStateV2::Building {
                physical: PhysicalGeneration::Text {
                    generation: IndexGenerationId::initial(),
                },
                build_operation_id: IndexOperationId::from_bytes([9; 16]).unwrap(),
            },
        ),
        Err(IndexV2ModelError::PhysicalDefinitionMismatch)
    ));

    let vector_definition = ValidatedVectorIndexDefinition::try_new(
        IndexElementKind::Node,
        "Doc",
        "embedding",
        None::<String>,
        3,
        VectorDistanceMetric::Cosine,
        16,
        32,
        64,
        0.5,
        4,
        0.75,
        true,
        0.25,
    )
    .unwrap();
    let dynamic = ValidatedDynamicIndexDefinition::Vector(vector_definition);
    assert!(matches!(
        IndexRecordV2::building(
            IndexId::initial(),
            dynamic,
            IndexRevision::initial(),
            PhysicalGeneration::Vector {
                generation: IndexGenerationId::initial(),
                layout: VectorPhysicalLayout::Unpartitioned {
                    physical_index_id: VectorPhysicalIndexId::initial(),
                },
                descriptor: VectorGenerationDescriptor::try_new_with_routing(
                    3,
                    VectorDistanceMetric::Euclidean,
                    ActiveVectorCodecV2::F32V1,
                    VectorScoreSemanticV2::SquaredEuclideanF32V1,
                    CosineNormPolicyV2::NotApplicable,
                    VectorRoutingLayoutV2::SimHashDirectoryV1,
                )
                .unwrap(),
            },
            IndexOperationId::from_bytes([10; 16]).unwrap(),
        ),
        Err(IndexV2ModelError::VectorDescriptorMismatch)
    ));
}
