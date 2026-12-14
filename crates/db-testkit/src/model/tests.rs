use std::collections::BTreeMap;
use std::num::{NonZeroU16, NonZeroU32};

use crate::action::{
    EntityRange, OracleF32, OracleF64, PropertyMutation, PropertyPatch, SecondaryRange, TextQuery,
    VectorValue,
};
use crate::lifecycle::AbsentIndex;

use super::*;

fn node(id: u64, text: &str, vector: [f32; 2]) -> WriteAction {
    WriteAction::InsertNode {
        id: EntityId::new(id),
        label: LabelName::try_new("Doc").unwrap(),
        properties: BTreeMap::from([
            (
                PropertyName::try_new("text").unwrap(),
                PropertyValue::String(text.to_string()),
            ),
            (
                PropertyName::try_new("embedding").unwrap(),
                PropertyValue::Vector(
                    VectorValue::try_new(
                        vector
                            .into_iter()
                            .map(|value| FiniteF32::try_new(value).unwrap())
                            .collect(),
                    )
                    .unwrap(),
                ),
            ),
        ]),
    }
}

#[test]
fn secondary_oracle_exact_numeric_and_typed_equality_are_independent() {
    let exactly_representable = PropertyValue::I64(9_007_199_254_740_992);
    let next_integer = PropertyValue::I64(9_007_199_254_740_993);
    let equal_f64 = PropertyValue::F64(OracleF64::new(9_007_199_254_740_992.0));
    assert!(secondary_values_equal(&exactly_representable, &equal_f64));
    assert!(!secondary_values_equal(&next_integer, &equal_f64));
    assert!(secondary_values_equal(
        &PropertyValue::F64(OracleF64::new(-0.0)),
        &PropertyValue::F32(OracleF32::new(0.0)),
    ));
    assert!(!secondary_values_equal(
        &PropertyValue::F64(OracleF64::new(f64::NAN)),
        &PropertyValue::F64(OracleF64::new(f64::NAN)),
    ));
    assert!(!secondary_values_equal(
        &PropertyValue::Bool(true),
        &PropertyValue::String("true".to_string()),
    ));
    assert!(!secondary_values_equal(
        &PropertyValue::Bytes(vec![1, 2]),
        &PropertyValue::String("[1, 2]".to_string()),
    ));
    assert!(!secondary_values_equal(
        &PropertyValue::I64Array(vec![1, 2]),
        &PropertyValue::I64Array(vec![8, 9]),
    ));
    assert!(secondary_values_equal(
        &PropertyValue::F64Array(vec![OracleF64::new(-0.0)]),
        &PropertyValue::F64Array(vec![OracleF64::new(0.0)]),
    ));
    assert!(!secondary_values_equal(
        &PropertyValue::F64Array(vec![OracleF64::new(f64::NAN)]),
        &PropertyValue::F64Array(vec![OracleF64::new(f64::NAN)]),
    ));

    let first = SecondaryRangeValue::I64(9_007_199_254_740_992);
    let second = SecondaryRangeValue::I64(9_007_199_254_740_993);
    let float = SecondaryRangeValue::F64(OracleF64::new(9_007_199_254_740_992.0));
    assert_eq!(
        secondary_range_compare(&first, &float),
        Some(Ordering::Equal)
    );
    assert_eq!(
        secondary_range_compare(&second, &float),
        Some(Ordering::Greater)
    );
    assert_eq!(
        secondary_range_compare(&float, &second),
        Some(Ordering::Less)
    );
    assert_eq!(
        secondary_range_compare(
            &SecondaryRangeValue::F64(OracleF64::new(f64::from_bits(1))),
            &SecondaryRangeValue::F64(OracleF64::new(f64::MIN_POSITIVE)),
        ),
        Some(Ordering::Less)
    );
    assert_eq!(
        secondary_range_compare(
            &SecondaryRangeValue::F64(OracleF64::new(f64::NEG_INFINITY)),
            &SecondaryRangeValue::I64(i64::MIN),
        ),
        Some(Ordering::Less)
    );
    assert_eq!(
        secondary_range_total_compare(
            &SecondaryRangeValue::I64(i64::MAX),
            &SecondaryRangeValue::DateTime(i64::MIN),
        ),
        Ordering::Less
    );
    assert_eq!(
        secondary_range_total_compare(
            &SecondaryRangeValue::DateTime(i64::MAX),
            &SecondaryRangeValue::String(String::new()),
        ),
        Ordering::Less
    );
}

#[test]
fn public_secondary_oracle_applies_missing_bounds_direction_ties_and_limit() {
    let missing_rows = vec![
        (EntityId::new(3), None),
        (EntityId::new(2), Some(PropertyValue::Null)),
        (
            EntityId::new(1),
            Some(PropertyValue::String("null".to_string())),
        ),
    ];
    assert_eq!(
        secondary_optional_equality_ids(&missing_rows, &PropertyValue::Null),
        vec![EntityId::new(2), EntityId::new(3)]
    );

    let range_rows = vec![
        (EntityId::new(3), SecondaryRangeValue::I64(0)),
        (
            EntityId::new(1),
            SecondaryRangeValue::F64(OracleF64::new(-0.0)),
        ),
        (EntityId::new(2), SecondaryRangeValue::I64(1)),
        (EntityId::new(4), SecondaryRangeValue::String(String::new())),
    ];
    let range = SecondaryRange::try_new(
        Some(SecondaryRangeBound::Inclusive(SecondaryRangeValue::I64(0))),
        Some(SecondaryRangeBound::Inclusive(SecondaryRangeValue::I64(1))),
        SecondaryRangeDirection::Descending,
        Some(NonZeroU32::new(3).unwrap()),
    )
    .unwrap();
    assert_eq!(
        secondary_range_ids(&range_rows, &range),
        vec![EntityId::new(2), EntityId::new(1), EntityId::new(3)]
    );
}

#[test]
fn graph_writes_are_atomic_and_traversal_range_projection_cover_shapes() {
    let mut graph = GraphModel::default();
    graph.apply(&node(1, "hello", [1.0, 0.0])).unwrap();
    graph.apply(&node(2, "world", [0.0, 1.0])).unwrap();
    graph
        .apply(&WriteAction::InsertEdge {
            id: EntityId::new(3),
            label: LabelName::try_new("NEXT").unwrap(),
            from: EntityId::new(1),
            to: EntityId::new(2),
            properties: BTreeMap::new(),
        })
        .unwrap();
    assert_eq!(
        graph
            .read_graph(&ReadAction::Traversal {
                start: EntityId::new(1),
                direction: TraversalDirection::Outgoing,
                max_depth: NonZeroU16::new(1).unwrap(),
            })
            .unwrap(),
        Some(ModelReadResult::Entities(vec![EntityRef::Node(
            EntityId::new(2)
        )]))
    );
    assert_eq!(
        graph
            .read_graph(&ReadAction::Range {
                kind: ElementKind::Node,
                range: EntityRange::try_new(EntityId::new(2), EntityId::new(9)).unwrap(),
            })
            .unwrap(),
        Some(ModelReadResult::Entities(vec![EntityRef::Node(
            EntityId::new(2)
        )]))
    );
    let before = graph.clone();
    assert!(graph
        .apply(&WriteAction::InsertEdge {
            id: EntityId::new(4),
            label: LabelName::try_new("BAD").unwrap(),
            from: EntityId::new(1),
            to: EntityId::new(99),
            properties: BTreeMap::new(),
        })
        .is_err());
    assert_eq!(graph, before);
}

#[test]
fn lifecycle_visibility_text_and_vector_oracles_are_independent() {
    let mut oracle = OracleState::default();
    oracle
        .apply_write(&node(1, "hello graph", [1.0, 0.0]))
        .unwrap();
    oracle
        .apply_write(&node(2, "hello storage", [0.0, 1.0]))
        .unwrap();

    let text = IndexDefinition::Text {
        name: IndexName::try_new("text").unwrap(),
        element: ElementKind::Node,
        property: PropertyName::try_new("text").unwrap(),
    };
    let created = AbsentIndex::new(text).create().unwrap();
    let (create, building) = created.into_parts();
    oracle.apply_index(&create).unwrap();
    assert!(oracle
        .read_at(
            oracle.sequence(),
            &ReadAction::Text {
                index: IndexName::try_new("text").unwrap(),
                query: TextQuery::try_new("hello").unwrap(),
                limit: NonZeroU32::new(10).unwrap(),
            },
        )
        .is_err());
    let (activate, _) = building.activate().into_parts();
    oracle.apply_index(&activate).unwrap();
    assert_eq!(
        oracle
            .read_at(
                oracle.sequence(),
                &ReadAction::Text {
                    index: IndexName::try_new("text").unwrap(),
                    query: TextQuery::try_new("hello graph").unwrap(),
                    limit: NonZeroU32::new(10).unwrap(),
                },
            )
            .unwrap(),
        ModelReadResult::Entities(vec![EntityRef::Node(EntityId::new(1))])
    );

    let vector = IndexDefinition::Vector {
        name: IndexName::try_new("vector").unwrap(),
        element: ElementKind::Node,
        property: PropertyName::try_new("embedding").unwrap(),
        dimension: NonZeroU32::new(2).unwrap(),
        metric: VectorMetric::Euclidean,
    };
    let created = AbsentIndex::new(vector).create().unwrap();
    let (create, building) = created.into_parts();
    oracle.apply_index(&create).unwrap();
    let (activate, _) = building.activate().into_parts();
    oracle.apply_index(&activate).unwrap();
    let result = oracle
        .read_at(
            oracle.sequence(),
            &ReadAction::Vector {
                index: IndexName::try_new("vector").unwrap(),
                vector: VectorValue::try_new(vec![
                    FiniteF32::try_new(1.0).unwrap(),
                    FiniteF32::try_new(0.0).unwrap(),
                ])
                .unwrap(),
                limit: NonZeroU32::new(1).unwrap(),
                metric: VectorMetric::Euclidean,
            },
        )
        .unwrap();
    let ModelReadResult::Scored(scored) = result else {
        panic!("expected scored vector result");
    };
    assert_eq!(scored[0].entity, EntityRef::Node(EntityId::new(1)));
    assert_eq!(scored[0].distance.get(), 0.0);
}

#[test]
fn secondary_oracle_uses_typed_equality_bounds_direction_and_limit() {
    let mut oracle = OracleState::default();
    for (id, rank) in [(1, -10), (2, -2), (3, -1), (4, 0), (5, 1)] {
        oracle
            .apply_write(&WriteAction::InsertNode {
                id: EntityId::new(id),
                label: LabelName::try_new("Doc").unwrap(),
                properties: BTreeMap::from([(
                    PropertyName::try_new("rank").unwrap(),
                    PropertyValue::I64(rank),
                )]),
            })
            .unwrap();
    }
    let definition = IndexDefinition::Secondary {
        name: IndexName::try_new("by-rank").unwrap(),
        element: ElementKind::Node,
        property: PropertyName::try_new("rank").unwrap(),
        unique: false,
    };
    let created = AbsentIndex::new(definition).create().unwrap();
    let (create, building) = created.into_parts();
    oracle.apply_index(&create).unwrap();
    let (activate, _) = building.activate().into_parts();
    oracle.apply_index(&activate).unwrap();

    assert_eq!(
        oracle
            .read_at(
                oracle.sequence(),
                &ReadAction::Secondary {
                    index: IndexName::try_new("by-rank").unwrap(),
                    value: PropertyValue::String("-2".to_string()),
                },
            )
            .unwrap(),
        ModelReadResult::Entities(Vec::new()),
        "typed equality must not coerce a string to an integer"
    );

    let range = crate::action::SecondaryRange::try_new(
        Some(SecondaryRangeBound::Inclusive(SecondaryRangeValue::I64(
            -10,
        ))),
        Some(SecondaryRangeBound::Exclusive(SecondaryRangeValue::I64(0))),
        SecondaryRangeDirection::Descending,
        NonZeroU32::new(2),
    )
    .unwrap();
    assert_eq!(
        oracle
            .read_at(
                oracle.sequence(),
                &ReadAction::SecondaryRange {
                    index: IndexName::try_new("by-rank").unwrap(),
                    range,
                },
            )
            .unwrap(),
        ModelReadResult::Entities(vec![
            EntityRef::Node(EntityId::new(3)),
            EntityRef::Node(EntityId::new(2)),
        ])
    );
}

#[test]
fn deterministic_secondary_workload_spans_lifecycle_mutation_drop_and_reopen() {
    let mut oracle = OracleState::default();
    for (id, rank) in [(1, -10), (2, -2)] {
        oracle
            .apply_write(&WriteAction::InsertNode {
                id: EntityId::new(id),
                label: LabelName::try_new("Doc").unwrap(),
                properties: BTreeMap::from([(
                    PropertyName::try_new("rank").unwrap(),
                    PropertyValue::I64(rank),
                )]),
            })
            .unwrap();
    }
    let definition = IndexDefinition::Secondary {
        name: IndexName::try_new("by-rank").unwrap(),
        element: ElementKind::Node,
        property: PropertyName::try_new("rank").unwrap(),
        unique: false,
    };
    let created = AbsentIndex::new(definition).create().unwrap();
    let (create, building) = created.into_parts();
    oracle.apply_index(&create).unwrap();
    oracle.apply_index(&building.build()).unwrap();
    oracle
        .apply_write(&WriteAction::Update {
            target: EntityRef::Node(EntityId::new(2)),
            patch: PropertyPatch::try_new(BTreeMap::from([(
                PropertyName::try_new("rank").unwrap(),
                PropertyMutation::Set(PropertyValue::I64(-1)),
            )]))
            .unwrap(),
        })
        .unwrap();
    let activated = building.activate();
    let (activate, active) = activated.into_parts();
    oracle.apply_index(&activate).unwrap();
    let range = crate::action::SecondaryRange::try_new(
        None,
        None,
        SecondaryRangeDirection::Ascending,
        None,
    )
    .unwrap();
    assert_eq!(
        oracle
            .read_at(
                oracle.sequence(),
                &ReadAction::SecondaryRange {
                    index: IndexName::try_new("by-rank").unwrap(),
                    range: range.clone(),
                },
            )
            .unwrap(),
        ModelReadResult::Entities(vec![
            EntityRef::Node(EntityId::new(1)),
            EntityRef::Node(EntityId::new(2)),
        ])
    );
    oracle
        .apply_write(&WriteAction::Delete {
            target: EntityRef::Node(EntityId::new(1)),
        })
        .unwrap();
    let dropped = active.drop_index();
    let (drop_action, retired) = dropped.into_parts();
    oracle.apply_index(&drop_action).unwrap();
    assert!(oracle
        .read_at(
            oracle.sequence(),
            &ReadAction::SecondaryRange {
                index: IndexName::try_new("by-rank").unwrap(),
                range: range.clone(),
            },
        )
        .is_err());
    let recreated = retired.recreate().unwrap();
    let (recreate, rebuilding) = recreated.into_parts();
    oracle.apply_index(&recreate).unwrap();
    oracle.apply_index(&rebuilding.build()).unwrap();
    let (reactivate, _) = rebuilding.activate().into_parts();
    oracle.apply_index(&reactivate).unwrap();

    let reopened: OracleState =
        serde_json::from_slice(&serde_json::to_vec(&oracle).unwrap()).unwrap();
    assert_eq!(
        reopened
            .read_at(
                reopened.sequence(),
                &ReadAction::SecondaryRange {
                    index: IndexName::try_new("by-rank").unwrap(),
                    range,
                },
            )
            .unwrap(),
        ModelReadResult::Entities(vec![EntityRef::Node(EntityId::new(2))])
    );
}

#[test]
fn lifecycle_rejects_illegal_sequences() {
    let definition = IndexDefinition::Secondary {
        name: IndexName::try_new("secondary").unwrap(),
        element: ElementKind::Node,
        property: PropertyName::try_new("text").unwrap(),
        unique: false,
    };
    let created = AbsentIndex::new(definition).create().unwrap();
    let (create, building) = created.into_parts();
    let activation = building.clone().activate();
    let mut model = LifecycleModel::default();
    assert!(model.apply(activation.action()).is_err());
    model.apply(&create).unwrap();
    let (activate, _) = activation.into_parts();
    model.apply(&activate).unwrap();
    assert!(model
        .active(&IndexName::try_new("secondary").unwrap())
        .is_some());
}

#[test]
fn mvcc_and_resource_models_reject_ordering_and_leak_failures() {
    let mut resources = ResourceAccounting::default();
    assert!(resources.release(ResourceKind::Snapshot).is_err());
    resources.acquire(ResourceKind::Snapshot).unwrap();
    assert!(resources.assert_quiescent().is_err());
    resources.release(ResourceKind::Snapshot).unwrap();
    resources.assert_quiescent().unwrap();
}
