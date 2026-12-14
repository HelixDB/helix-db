use super::super::super::test_support;
use super::*;
use helix_ast::query::QueryValue;
use helix_ast::value::PropertyValue;
use helix_planner::context;

fn name(value: &str) -> ir::NonEmptyString {
    test_support::name(value)
}

fn active_handle(
    definition: crate::index_lifecycle::ValidatedDynamicIndexDefinition,
    physical: crate::index_lifecycle::PhysicalGeneration,
) -> crate::index_lifecycle::ActiveIndexHandle {
    let building = crate::index_lifecycle::IndexRecordV2::building(
        crate::index_lifecycle::IndexId::initial(),
        definition,
        crate::index_lifecycle::IndexRevision::initial(),
        physical,
        crate::index_lifecycle::IndexOperationId::new_v4(),
    )
    .expect("exact dispatch fixture starts building");
    let active = building
        .transition(crate::index_lifecycle::IndexStateTransition::Activate)
        .expect("exact dispatch fixture activates");
    crate::index_lifecycle::ActiveIndexHandle::try_from_record(
        crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
        &active,
    )
    .expect("active fixture projects one authorized handle")
}

fn secondary_handle(
    definition: crate::config::SecondaryIndexDefinition,
) -> crate::index_lifecycle::ActiveIndexHandle {
    active_handle(
        crate::index_lifecycle::ValidatedDynamicIndexDefinition::try_from(definition)
            .expect("secondary dispatch fixture validates"),
        crate::index_lifecycle::PhysicalGeneration::Secondary {
            generation: crate::index_lifecycle::IndexGenerationId::initial(),
        },
    )
}

#[tokio::test]
async fn index_value_converts_literals_and_runtime_parameters() {
    let db = test_support::open_db("access-index-value-conversion").await;
    let static_param = name("static_age");
    let dynamic_param = name("dynamic_name");
    let ctx = ExecutionContext::new(
        &db,
        context::ParamBindings::default()
            .with_value(static_param.clone(), PropertyValue::I64(42))
            .with_query_value(
                dynamic_param.clone(),
                QueryValue::String("alice".to_string()),
            ),
    );
    let literal = ir::IndexValue::Literal(
        ir::SecondaryIndexLiteral::new(PropertyValue::from("active"))
            .expect("literal is secondary-index compatible"),
    );

    assert_eq!(
        ctx.index_value(&literal).expect("literal converts"),
        DbPropertyValue::String("active".to_string())
    );
    assert_eq!(
        ctx.index_value(&ir::IndexValue::Param(static_param))
            .expect("static parameter converts"),
        DbPropertyValue::I64(42)
    );
    assert_eq!(
        ctx.index_value(&ir::IndexValue::Param(dynamic_param))
            .expect("dynamic parameter converts"),
        DbPropertyValue::String("alice".to_string())
    );
}

#[tokio::test]
async fn index_value_rejects_missing_parameters() {
    let db = test_support::open_db("access-index-value-missing-param").await;
    let ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let err = ctx
        .index_value(&ir::IndexValue::Param(name("missing")))
        .expect_err("missing parameter should fail");

    assert!(err.to_string().contains("parameter `missing` is not bound"));
}

#[tokio::test]
async fn direct_storage_dispatches_all_index_lookup_contracts() {
    let config = test_support::in_memory_config("access-reader-index-lookups")
        .with_equality_index("User", "status")
        .with_edge_equality_index("FOLLOWS", "status");
    let writer = test_support::open_db_with_config(config.clone()).await;
    let alice = test_support::add_node_with_properties(
        &writer,
        "User",
        vec![("status", PropertyValue::from("active"))],
    )
    .await;
    let bob = test_support::add_user(&writer, "bob").await;
    let edge = test_support::add_edge_with_properties(
        &writer,
        alice,
        bob,
        "FOLLOWS",
        vec![("status", PropertyValue::from("active"))],
    )
    .await;
    let mut writer_context = ExecutionContext::new(&writer, context::ParamBindings::default());
    // Direct writer reads obey the same ownership contract as snapshot
    // reads: reject before decoding, then retain the charge through iteration.
    for limit in [1, 1_000_000] {
        let budget = query_resources::Budget::new(limit);
        writer_context.row_memory = Some(budget.clone());
        let result = writer_context.lookup_edge_pair_index(alice, bob).await;
        assert_eq!(budget.reads().point_gets, 1);
        if limit == 1 {
            assert!(matches!(
                result,
                Err(HelixDbError::QueryMemoryLimitExceeded)
            ));
        } else {
            let ids = result.unwrap();
            assert!(budget.available() < limit);
            assert_eq!(ids.into_iter().collect::<Vec<_>>(), vec![edge]);
            assert!(writer_context
                .lookup_equality_index_set("$label", &DbPropertyValue::Null)
                .await
                .unwrap()
                .is_empty());
            assert!(matches!(
                writer_context
                    .lookup_equality_index_set("unscoped", &DbPropertyValue::Null)
                    .await,
                Err(HelixDbError::IndexLifecycleUnavailable { .. })
            ));
        }
        assert_eq!(budget.available(), limit);
    }
    drop(writer);
    let reader = test_support::open_reader_with_config(config).await;
    let context = ExecutionContext::new(&reader, context::ParamBindings::default());

    assert_eq!(
        context
            .lookup_equality_index_set(
                &crate::config::scoped_secondary_index_property("User", "status"),
                &DbPropertyValue::String("active".to_string()),
            )
            .await
            .expect("reader node equality lookup succeeds")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![alice]
    );
    assert_eq!(
        context
            .lookup_global_edge_label_index("FOLLOWS")
            .await
            .expect("reader global edge label lookup succeeds")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![edge]
    );
    assert_eq!(
        context
            .lookup_neighbors_by_label(
                crate::encoding::indexes::EdgeDirection::Out,
                alice,
                "FOLLOWS"
            )
            .await
            .expect("reader out-neighbor lookup succeeds")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![bob]
    );
    assert_eq!(
        context
            .lookup_neighbors_by_label(crate::encoding::indexes::EdgeDirection::In, bob, "FOLLOWS")
            .await
            .expect("reader in-neighbor lookup succeeds")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![alice]
    );
    assert_eq!(
        context
            .lookup_edge_pair_index(alice, bob)
            .await
            .expect("reader edge-pair lookup succeeds")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![edge]
    );
    assert_eq!(
        context
            .get_edge_endpoints(edge)
            .await
            .expect("reader endpoint lookup succeeds"),
        Some((alice, bob))
    );
}

#[tokio::test]
async fn exact_equality_dispatch_rejects_every_wrong_catalog_lane() {
    use crate::encoding::v2::keys::scope::DataScope;

    let db = test_support::open_db("access-exact-equality-lanes").await;
    let value = DbPropertyValue::String("active".to_string());
    let batch_values = [
        value.clone(),
        DbPropertyValue::String("missing".to_string()),
    ];
    let oversized_key = catalog::ScopedPropertyKey::try_new(
        "x".repeat(crate::index_lifecycle::INDEX_COMPONENT_MAX_LEN + 1),
        "status",
    )
    .expect("planner key validates non-empty components");
    let context = ExecutionContext::new(&db, context::ParamBindings::default());
    assert!(context
        .lookup_managed_equality_literal_batch(
            crate::index_lifecycle::IndexElementKind::Node,
            &oversized_key,
            &batch_values,
        )
        .await
        .is_err());
    assert!(context
        .lookup_managed_equality_point_exact(
            crate::index_lifecycle::IndexElementKind::Node,
            &oversized_key,
            &value,
            false,
        )
        .await
        .is_err());

    let node_unique = secondary_handle(
        crate::config::SecondaryIndexDefinition::node_unique_equality("User", "status")
            .expect("node unique definition validates"),
    );
    assert!(lookup_managed_active_point_exact(
        None,
        &LiveView::writer(db.inner_db().as_ref()),
        &node_unique,
        &value,
        true,
    )
    .await
    .expect("matching unique lane reads literally")
    .is_empty());
    assert!(lookup_managed_active_point_exact(
        None,
        &LiveView::writer(db.inner_db().as_ref()),
        &node_unique,
        &value,
        false,
    )
    .await
    .is_err());

    let edge_equality = secondary_handle(
        crate::config::SecondaryIndexDefinition::edge_equality("FOLLOWS", "status")
            .expect("edge equality definition validates"),
    );
    assert!(lookup_managed_active_point_exact(
        None,
        &LiveView::writer(db.inner_db().as_ref()),
        &edge_equality,
        &value,
        false,
    )
    .await
    .expect("edge equality uses its non-unique lane")
    .is_empty());
    assert!(lookup_managed_active_point_exact(
        None,
        &LiveView::writer(db.inner_db().as_ref()),
        &edge_equality,
        &value,
        true,
    )
    .await
    .is_err());

    let edge_unique = secondary_handle(
        crate::config::SecondaryIndexDefinition::edge_unique_equality("FOLLOWS", "status")
            .expect("edge unique definition validates"),
    );
    assert!(lookup_managed_active_point_exact(
        None,
        &LiveView::writer(db.inner_db().as_ref()),
        &edge_unique,
        &value,
        true,
    )
    .await
    .expect("matching unique edge lane reads literally")
    .is_empty());
    assert!(lookup_managed_active_point_exact(
        None,
        &LiveView::writer(db.inner_db().as_ref()),
        &edge_unique,
        &value,
        false,
    )
    .await
    .is_err());

    for range in [
        crate::config::SecondaryIndexDefinition::node_range("User", "status")
            .expect("node range definition validates"),
        crate::config::SecondaryIndexDefinition::edge_range("FOLLOWS", "status")
            .expect("edge range definition validates"),
    ] {
        assert!(lookup_managed_active_point_exact(
            None,
            &LiveView::writer(db.inner_db().as_ref()),
            &secondary_handle(range),
            &value,
            false,
        )
        .await
        .is_err());
    }

    let vector_definition =
        crate::index_lifecycle::ValidatedVectorIndexDefinition::try_from_runtime(
            &crate::config::VectorIndexDefinition::new_node(
                "User",
                "embedding",
                2,
                crate::search::vector::VectorDistanceMetric::Cosine,
            )
            .expect("vector definition validates"),
        )
        .expect("runtime vector definition enters V2");
    let vector_descriptor =
        crate::index_lifecycle::VectorGenerationDescriptor::for_definition(&vector_definition);
    let vector_handle = active_handle(
        crate::index_lifecycle::ValidatedDynamicIndexDefinition::Vector(vector_definition),
        crate::index_lifecycle::PhysicalGeneration::Vector {
            generation: crate::index_lifecycle::IndexGenerationId::initial(),
            layout: crate::index_lifecycle::VectorPhysicalLayout::Unpartitioned {
                physical_index_id: crate::index_lifecycle::VectorPhysicalIndexId::initial(),
            },
            descriptor: vector_descriptor,
        },
    );
    assert!(lookup_managed_active_point_exact(
        None,
        &LiveView::writer(db.inner_db().as_ref()),
        &vector_handle,
        &value,
        false,
    )
    .await
    .is_err());

    let prepared_db = test_support::open_db_with_config(
        test_support::in_memory_config("access-prepared-exact-equality")
            .with_equality_index("User", "status"),
    )
    .await;
    let alice = test_support::add_node_with_properties(
        &prepared_db,
        "User",
        vec![("status", PropertyValue::from("active"))],
    )
    .await;
    let prepared = prepared_db
        .planner_context_scoped_prepared(
            context::ParamBindings::default(),
            DataScope::LegacyUnscoped,
        )
        .await
        .expect("prepared request captures its exact catalog");
    let mut prepared_context = ExecutionContext::new_scoped_controlled_with_catalog_freshness(
        &prepared_db,
        context::ParamBindings::default(),
        DataScope::LegacyUnscoped,
        crate::execution_control::ExecutionControl::unlimited(),
        super::super::super::runtime_context::PendingCatalogFreshness::Prepared(
            prepared.into_catalog_proof(),
        ),
    );
    prepared_context
        .enable_request_read_view()
        .await
        .expect("prepared read view opens");
    let node_key = catalog::ScopedPropertyKey::try_new("User", "status").unwrap();
    let missing_key = catalog::ScopedPropertyKey::try_new("Missing", "status").unwrap();
    assert_eq!(
        prepared_context
            .lookup_managed_equality_literal_batch(
                crate::index_lifecycle::IndexElementKind::Node,
                &node_key,
                &batch_values,
            )
            .await
            .expect("prepared catalog literal batch succeeds")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![alice]
    );
    assert!(prepared_context
        .lookup_managed_equality_literal_batch(
            crate::index_lifecycle::IndexElementKind::Node,
            &missing_key,
            &batch_values,
        )
        .await
        .is_err());
    assert!(prepared_context
        .lookup_managed_equality_point_exact(
            crate::index_lifecycle::IndexElementKind::Node,
            &missing_key,
            &value,
            false,
        )
        .await
        .is_err());
    // Dynamic membership uses the same captured Active catalog as exact
    // literal access, including rejection of identities outside that view.
    let budget = query_resources::Budget::new(1024 * 1024);
    prepared_context.row_memory = Some(budget.clone());
    let ids = prepared_context
        .lookup_managed_equality_union(
            crate::index_lifecycle::IndexElementKind::Node,
            &node_key,
            &batch_values,
        )
        .await
        .unwrap();
    let retained = budget.available();
    assert!(retained < 1024 * 1024);
    let mut ids = ids.into_iter();
    assert_eq!(ids.next(), Some(alice));
    assert_eq!(budget.available(), retained);
    assert_eq!(ids.next(), None);
    drop(ids);
    assert_eq!(budget.available(), 1024 * 1024);
    assert!(matches!(
        prepared_context
            .lookup_managed_equality_union(
                crate::index_lifecycle::IndexElementKind::Node,
                &missing_key,
                &batch_values,
            )
            .await,
        Err(HelixDbError::IndexLifecycleUnavailable { .. })
    ));
    prepared_context
        .close_request_read_view()
        .expect("prepared read view closes");

    let fallback_db = test_support::open_db("access-corrupt-exact-equality").await;
    let corrupt_identity = secondary_identity(
        crate::index_lifecycle::IndexIdentityFamily::SecondaryEquality,
        crate::index_lifecycle::IndexElementKind::Node,
        "Corrupt",
        "status",
    )
    .unwrap();
    let building_definition = crate::index_lifecycle::ValidatedDynamicIndexDefinition::try_from(
        crate::config::SecondaryIndexDefinition::node_equality("Building", "status").unwrap(),
    )
    .unwrap();
    let building_identity = building_definition.identity();
    let building_record = crate::index_lifecycle::IndexRecordV2::building(
        crate::index_lifecycle::IndexId::initial(),
        building_definition,
        crate::index_lifecycle::IndexRevision::initial(),
        crate::index_lifecycle::PhysicalGeneration::Secondary {
            generation: crate::index_lifecycle::IndexGenerationId::initial(),
        },
        crate::index_lifecycle::IndexOperationId::new_v4(),
    )
    .unwrap();
    let index_key = |identity| {
        crate::encoding::v2::keys::ManagedIndexKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: crate::encoding::v2::keys::ScopedKey::index_record(identity),
        }
        .to_bytes()
    };
    fallback_db
        .inner_db()
        .put(
            index_key(corrupt_identity),
            bytes::Bytes::from_static(b"corrupt"),
        )
        .await
        .unwrap();
    fallback_db
        .inner_db()
        .put(
            index_key(building_identity),
            crate::encoding::v2::values::encode_index_record(&building_record),
        )
        .await
        .unwrap();
    let mut fallback_context =
        ExecutionContext::new(&fallback_db, context::ParamBindings::default());
    fallback_context.enable_request_read_view().await.unwrap();
    for label in ["Corrupt", "Building"] {
        let key = catalog::ScopedPropertyKey::try_new(label, "status").unwrap();
        assert!(fallback_context
            .lookup_managed_equality_literal_batch(
                crate::index_lifecycle::IndexElementKind::Node,
                &key,
                &batch_values,
            )
            .await
            .is_err());
    }
    fallback_context.close_request_read_view().unwrap();
}

#[tokio::test]
async fn active_transaction_dispatches_index_lookup_contracts() {
    let config = test_support::in_memory_config("access-active-index-lookups")
        .with_equality_index("User", "status")
        .with_edge_equality_index("FOLLOWS", "status");
    let db = test_support::open_db_with_config(config).await;
    let alice = test_support::add_node_with_properties(
        &db,
        "User",
        vec![("status", PropertyValue::from("active"))],
    )
    .await;
    let bob = test_support::add_user(&db, "bob").await;
    let edge = test_support::add_edge_with_properties(
        &db,
        alice,
        bob,
        "FOLLOWS",
        vec![("status", PropertyValue::from("active"))],
    )
    .await;
    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    context
        .enable_request_write_scope()
        .await
        .expect("transaction and its exact mutation catalog open together");
    let node_key = catalog::ScopedPropertyKey::try_new("User", "status").unwrap();
    let missing_key = catalog::ScopedPropertyKey::try_new("Missing", "status").unwrap();

    assert_eq!(
        context
            .lookup_managed_equality_literal_batch(
                crate::index_lifecycle::IndexElementKind::Node,
                &node_key,
                &[
                    DbPropertyValue::String("active".to_string()),
                    DbPropertyValue::String("missing".to_string()),
                ],
            )
            .await
            .expect("transaction exact literal batch succeeds")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![alice]
    );
    assert_eq!(
        context
            .lookup_managed_equality_point_exact(
                crate::index_lifecycle::IndexElementKind::Node,
                &node_key,
                &DbPropertyValue::String("active".to_string()),
                false,
            )
            .await
            .expect("transaction exact point read succeeds")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![alice]
    );
    assert!(context
        .lookup_managed_equality_literal_batch(
            crate::index_lifecycle::IndexElementKind::Node,
            &missing_key,
            &[
                DbPropertyValue::String("active".to_string()),
                DbPropertyValue::String("missing".to_string()),
            ],
        )
        .await
        .is_err());
    assert!(context
        .lookup_managed_equality_point_exact(
            crate::index_lifecycle::IndexElementKind::Node,
            &missing_key,
            &DbPropertyValue::String("active".to_string()),
            false,
        )
        .await
        .is_err());
    assert!(context
        .lookup_managed_equality_point_exact(
            crate::index_lifecycle::IndexElementKind::Node,
            &node_key,
            &DbPropertyValue::String("active".to_string()),
            true,
        )
        .await
        .is_err());

    assert_eq!(
        context
            .lookup_equality_index_set(
                &crate::config::scoped_secondary_index_property("User", "status"),
                &DbPropertyValue::String("active".to_string()),
            )
            .await
            .expect("transaction node equality lookup succeeds")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![alice]
    );
    assert_eq!(
        context
            .lookup_neighbors_by_label(crate::encoding::indexes::EdgeDirection::In, bob, "FOLLOWS")
            .await
            .expect("transaction in-neighbor lookup succeeds")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![alice]
    );
    assert_eq!(
        context
            .get_edge_endpoints(edge)
            .await
            .expect("transaction endpoint lookup succeeds"),
        Some((alice, bob))
    );
    assert_eq!(
        context
            .lookup_edge_pair_index(alice, bob)
            .await
            .expect("transaction edge pair lookup succeeds")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![edge]
    );
    assert!(context
        .lookup_edge_pair_index(bob, alice)
        .await
        .expect("transaction reverse pair lookup succeeds")
        .is_empty());
    context.abort_request_write_scope();
    assert!(context
        .lookup_managed_equality_literal_batch(
            crate::index_lifecycle::IndexElementKind::Node,
            &node_key,
            &[
                DbPropertyValue::String("active".to_string()),
                DbPropertyValue::String("missing".to_string()),
            ],
        )
        .await
        .is_err());
    assert!(context
        .lookup_managed_equality_point_exact(
            crate::index_lifecycle::IndexElementKind::Node,
            &node_key,
            &DbPropertyValue::String("active".to_string()),
            false,
        )
        .await
        .is_err());
    context
        .enable_request_read_view()
        .await
        .expect("exact fallback request snapshot opens");
    assert_eq!(
        context
            .lookup_managed_equality_literal_batch(
                crate::index_lifecycle::IndexElementKind::Node,
                &node_key,
                &[
                    DbPropertyValue::String("active".to_string()),
                    DbPropertyValue::String("missing".to_string()),
                ],
            )
            .await
            .expect("snapshot fallback literal batch succeeds")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![alice]
    );
    assert_eq!(
        context
            .lookup_managed_equality_point_exact(
                crate::index_lifecycle::IndexElementKind::Node,
                &node_key,
                &DbPropertyValue::String("active".to_string()),
                false,
            )
            .await
            .expect("snapshot fallback point read succeeds")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![alice]
    );
    assert!(context
        .lookup_managed_equality_literal_batch(
            crate::index_lifecycle::IndexElementKind::Node,
            &missing_key,
            &[
                DbPropertyValue::String("active".to_string()),
                DbPropertyValue::String("missing".to_string()),
            ],
        )
        .await
        .is_err());
    assert!(context
        .lookup_managed_equality_point_exact(
            crate::index_lifecycle::IndexElementKind::Node,
            &missing_key,
            &DbPropertyValue::String("active".to_string()),
            false,
        )
        .await
        .is_err());
    context
        .close_request_read_view()
        .expect("exact fallback request snapshot closes");
}

#[tokio::test]
async fn request_snapshot_excludes_concurrent_edge_index_and_endpoint_phantoms() {
    let db = test_support::open_db("access-edge-index-request-snapshot").await;
    let alice = test_support::add_user(&db, "alice").await;
    let bob = test_support::add_user(&db, "bob").await;
    let carol = test_support::add_user(&db, "carol").await;
    let original = test_support::add_edge(&db, alice, bob, "FOLLOWS").await;
    let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
    context
        .enable_request_read_view()
        .await
        .expect("request snapshot opens");

    let concurrent = test_support::add_edge(&db, alice, carol, "FOLLOWS").await;

    assert_eq!(
        context
            .lookup_global_edge_label_index("FOLLOWS")
            .await
            .expect("global label lookup uses the request snapshot")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![original]
    );
    assert_eq!(
        context
            .lookup_neighbors_by_label(
                crate::encoding::indexes::EdgeDirection::Out,
                alice,
                "FOLLOWS"
            )
            .await
            .expect("out-neighbor lookup uses the request snapshot")
            .into_iter()
            .collect::<Vec<_>>(),
        vec![bob]
    );
    assert!(context
        .lookup_neighbors_by_label(
            crate::encoding::indexes::EdgeDirection::In,
            carol,
            "FOLLOWS"
        )
        .await
        .expect("in-neighbor lookup uses the request snapshot")
        .is_empty());
    assert!(context
        .lookup_edge_pair_index(alice, carol)
        .await
        .expect("edge-pair lookup uses the request snapshot")
        .is_empty());
    assert_eq!(
        context
            .get_edge_endpoints(concurrent)
            .await
            .expect("endpoint lookup uses the request snapshot"),
        None
    );
    context
        .close_request_read_view()
        .expect("request snapshot closes");
}
