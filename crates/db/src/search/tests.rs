use super::*;
use crate::config::scoped_secondary_index_property;
use crate::encoding::indexes::equality::EqualityIndexKey;
use crate::encoding::indexes::hash_property_value;
use slatedb::IsolationLevel;

/// The node label row key is the row graph writes file and every node
/// label read reads: exact `NodeLabel` keys after label identity, the
/// retired hash `$label` equality keys before it, in either scope.
#[test]
fn node_label_row_keys_name_the_stored_label_rows() {
    use crate::encoding::v2::keys::scope::TenantId;
    for scope in [
        DataScope::LegacyUnscoped,
        DataScope::Tenant(TenantId::from_u128(7)),
    ] {
        assert_eq!(
            node_label_row_key(LabelRowLayout::Exact, "User", scope),
            Some(
                DataKey::Data {
                    scope,
                    kind: DataKeyKind::PropertyIndex(PropertyIndexKey::NodeLabel(
                        label::NodeLabelKey::new(label::LabelIdentity::new("User").unwrap()),
                    )),
                }
                .to_bytes()
            ),
        );
        assert_eq!(
            node_label_row_key(LabelRowLayout::Hash, "User", scope),
            Some(
                DataKey::Data {
                    scope,
                    kind: DataKeyKind::PropertyIndex(PropertyIndexKey::Equality(
                        label_hash::LegacyNodeLabelKey::for_label("User"),
                    )),
                }
                .to_bytes()
            ),
        );
        let long = "L".repeat(label::MAX_LABEL_LEN + 1);
        assert_eq!(
            node_label_row_key(LabelRowLayout::Exact, &long, scope),
            None
        );
        assert!(node_label_row_key(LabelRowLayout::Hash, &long, scope).is_some());
    }
}

#[test]
fn property_value_hash_distinguishes_variant_types() {
    assert_ne!(
        hash_property_value_component(&PropertyValue::Bool(true)),
        hash_property_value_component(&PropertyValue::I64(1))
    );
    assert_ne!(
        hash_property_value_component(&PropertyValue::F64(1.0)),
        hash_property_value_component(&PropertyValue::F32(1.0))
    );
}

/// Tenant-scoped index names embed this hash. A typed datetime list names
/// the same index as the generic array of datetimes it used to be stored as.
#[test]
fn property_value_hash_of_a_datetime_list_is_its_generic_array_hash() {
    assert_eq!(
        hash_property_value_component(&PropertyValue::DateTimeArray(vec![-1, 7])),
        hash_property_value_component(&PropertyValue::Array(vec![
            PropertyValue::DateTime(-1),
            PropertyValue::DateTime(7),
        ]))
    );
    assert_ne!(
        hash_property_value_component(&PropertyValue::DateTimeArray(vec![-1, 7])),
        hash_property_value_component(&PropertyValue::I64Array(vec![-1, 7]))
    );
}
#[tokio::test]
async fn node_equality_index_is_tenant_scoped_and_reports_malformed_bitmaps() {
    let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
        database: "search-node-equality-tenant-and-malformed".to_string(),
    })
    .await
    .expect("db opens");
    let txn = db
        .inner_db()
        .begin(IsolationLevel::Snapshot)
        .expect("transaction starts");
    let tenant_a =
        crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000A")
            .expect("valid tenant");
    let tenant_b =
        crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000B")
            .expect("valid tenant");
    let scope_a = DataScope::Tenant(tenant_a);
    let scope_b = DataScope::Tenant(tenant_b);

    add_to_equality_index_scoped(&txn, "status", "active", 10, scope_a)
        .expect("tenant a equality write succeeds");
    add_to_equality_index_scoped(&txn, "status", "active", 20, scope_b)
        .expect("tenant b equality write succeeds");

    assert_eq!(
        lookup_equality_index_scoped(&txn, "status", "active", scope_a)
            .await
            .expect("tenant a lookup succeeds"),
        vec![10]
    );
    assert_eq!(
        lookup_equality_index_scoped(&txn, "status", "active", scope_b)
            .await
            .expect("tenant b lookup succeeds"),
        vec![20]
    );
    assert!(lookup_equality_index(&txn, "status", "active")
        .await
        .expect("legacy lookup succeeds")
        .is_empty());

    let malformed_key = DataKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::Equality(EqualityIndexKey::new(
            hash_property_name("broken"),
            hash_property_value("value"),
        ))),
    }
    .to_bytes();
    txn.put(&malformed_key, Bytes::from_static(b"not a roaring bitmap"))
        .expect("malformed bitmap write succeeds");

    assert!(lookup_equality_index(&txn, "broken", "value")
        .await
        .expect_err("malformed bitmap should fail")
        .to_string()
        .contains("Failed to decode RoaringTreemap"));
}

#[tokio::test]
async fn shared_bitmap_staging_never_reads_a_corrupt_row() {
    for present in [false, true] {
        let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
            database: format!("search-corrupt-shared-bitmap-{present}"),
        })
        .await
        .expect("db opens");
        let key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::PropertyIndex(PropertyIndexKey::Equality(EqualityIndexKey::new(
                hash_property_name("status"),
                hash_property_value("corrupt"),
            ))),
        }
        .to_bytes();
        let corrupt = Bytes::from_static(b"not-a-shared-bitmap");
        db.inner_db().put(&key, corrupt.clone()).await.unwrap();

        let txn = db
            .inner_db()
            .begin(IsolationLevel::SerializableSnapshot)
            .unwrap();
        stage_shared_bitmap_membership(&txn, &key, 7, present)
            .unwrap_or_else(|error| panic!("present={present}: {error}"));
        assert!(txn.get(&key).await.is_err(), "present={present}");
        txn.rollback();
        assert_eq!(db.inner_db().get(&key).await.unwrap(), Some(corrupt));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn concurrent_bitmap_inserts_cover_every_family_and_tenant_scope() {
    const INSERTS_PER_TENANT: u64 = 16;

    let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
        database: "search-concurrent-bitmap-families".to_string(),
    })
    .await
    .expect("db opens");
    let tenant_a =
        crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000A")
            .expect("valid tenant");
    let tenant_b =
        crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000B")
            .expect("valid tenant");
    let normal_property = scoped_secondary_index_property("User", "status");

    for (scope, node_start, edge_start) in [
        (DataScope::Tenant(tenant_a), 1_000_u64, 10_000_u64),
        (DataScope::Tenant(tenant_b), 2_000_u64, 20_000_u64),
    ] {
        let mut transactions = Vec::new();
        for offset in 0..INSERTS_PER_TENANT {
            let node_id = node_start + offset;
            let edge_id = edge_start + offset;
            let txn = db
                .inner_db()
                .begin(IsolationLevel::SerializableSnapshot)
                .expect("transaction starts");

            add_to_equality_index_scoped(&txn, "$label", "User", node_id, scope)
                .expect("node label insert succeeds");
            add_to_equality_index_scoped(&txn, &normal_property, "active", node_id, scope)
                .expect("node equality insert succeeds");
            add_to_edge_label_index_scoped(&txn, 31, node_id + 30_000, "FOLLOWS", scope)
                .expect("outgoing edge-label insert succeeds");
            add_to_edge_label_index_scoped(&txn, node_id + 40_000, 32, "FOLLOWS", scope)
                .expect("incoming edge-label insert succeeds");
            add_to_edge_equality_index_scoped(&txn, 41, 42, edge_id, "status", "active", scope)
                .expect("edge equality insert succeeds");
            add_to_global_edge_label_index_scoped(&txn, "FOLLOWS", edge_id, scope)
                .expect("global edge-label insert succeeds");
            add_to_edge_pair_index_scoped(&txn, 51, 52, edge_id, scope)
                .expect("edge-pair insert succeeds");
            transactions.push(txn);
        }

        for result in
            futures::future::join_all(transactions.into_iter().map(|txn| txn.commit())).await
        {
            result.expect("commutative bitmap transaction commits");
        }
    }

    let read = db
        .inner_db()
        .begin(IsolationLevel::Snapshot)
        .expect("read transaction starts");
    for (scope, node_start, edge_start) in [
        (DataScope::Tenant(tenant_a), 1_000_u64, 10_000_u64),
        (DataScope::Tenant(tenant_b), 2_000_u64, 20_000_u64),
    ] {
        let expected_nodes = (node_start..node_start + INSERTS_PER_TENANT).collect::<Vec<_>>();
        let expected_edges = (edge_start..edge_start + INSERTS_PER_TENANT).collect::<Vec<_>>();

        assert_eq!(
            lookup_equality_index_scoped(&read, "$label", "User", scope)
                .await
                .expect("node-label lookup succeeds"),
            expected_nodes,
        );
        assert_eq!(
            lookup_equality_index_scoped(&read, &normal_property, "active", scope)
                .await
                .expect("node-equality lookup succeeds"),
            expected_nodes,
        );
        assert_eq!(
            lookup_out_neighbors_by_label_scoped(&read, 31, "FOLLOWS", scope)
                .await
                .expect("outgoing edge-label lookup succeeds")
                .iter()
                .collect::<Vec<_>>(),
            expected_nodes
                .iter()
                .map(|node_id| node_id + 30_000)
                .collect::<Vec<_>>(),
        );
        assert_eq!(
            lookup_in_neighbors_by_label_scoped(&read, 32, "FOLLOWS", scope)
                .await
                .expect("incoming edge-label lookup succeeds")
                .iter()
                .collect::<Vec<_>>(),
            expected_nodes
                .iter()
                .map(|node_id| node_id + 40_000)
                .collect::<Vec<_>>(),
        );
        assert_eq!(
            lookup_edges_out_by_equality_scoped(&read, 41, "status", "active", scope,)
                .await
                .expect("outgoing edge-equality lookup succeeds")
                .iter()
                .collect::<Vec<_>>(),
            expected_edges,
        );
        assert_eq!(
            lookup_edges_in_by_equality_scoped(&read, 42, "status", "active", scope)
                .await
                .expect("incoming edge-equality lookup succeeds")
                .iter()
                .collect::<Vec<_>>(),
            expected_edges,
        );
        assert_eq!(
            lookup_global_edge_equality_index_scoped(&read, "status", "active", scope,)
                .await
                .expect("global edge-equality lookup succeeds")
                .iter()
                .collect::<Vec<_>>(),
            expected_edges,
        );
        assert_eq!(
            lookup_global_edge_label_index_scoped(&read, "FOLLOWS", scope)
                .await
                .expect("global edge-label lookup succeeds")
                .iter()
                .collect::<Vec<_>>(),
            expected_edges,
        );
        assert_eq!(
            lookup_edge_pair_index_scoped(&read, 51, 52, scope)
                .await
                .expect("edge-pair lookup succeeds")
                .iter()
                .collect::<Vec<_>>(),
            expected_edges,
        );
    }
    assert!(
        lookup_equality_index(&read, "$label", "User")
            .await
            .expect("legacy node-label lookup succeeds")
            .is_empty(),
        "tenant writes must not leak into the legacy scope",
    );
}

#[tokio::test]
async fn bitmap_disjoint_insert_and_remove_commit_in_both_orders() {
    let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
        database: "search-bitmap-insert-remove-races".to_string(),
    })
    .await
    .expect("db opens");

    for (value, insert_commits_first) in [("insert-first", true), ("remove-first", false)] {
        let seed = db
            .inner_db()
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("seed transaction starts");
        add_to_equality_index(&seed, "race", value, 1).expect("seed insert succeeds");
        seed.commit().await.expect("seed transaction commits");

        let insert = db
            .inner_db()
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("insert transaction starts");
        let remove = db
            .inner_db()
            .begin(IsolationLevel::SerializableSnapshot)
            .expect("remove transaction starts");
        add_to_equality_index(&insert, "race", value, 2).expect("racing insert buffers");
        remove_from_equality_index(&remove, "race", value, 1).expect("racing removal buffers");

        if insert_commits_first {
            insert.commit().await.expect("insert commits first");
            remove.commit().await.expect("disjoint removal commits");
        } else {
            remove.commit().await.expect("removal commits first");
            insert.commit().await.expect("disjoint insert commits");
        }
    }

    let read = db
        .inner_db()
        .begin(IsolationLevel::Snapshot)
        .expect("read transaction starts");
    assert_eq!(
        lookup_equality_index(&read, "race", "insert-first")
            .await
            .expect("insert-first lookup succeeds"),
        vec![2],
    );
    assert_eq!(
        lookup_equality_index(&read, "race", "remove-first")
            .await
            .expect("remove-first lookup succeeds"),
        vec![2]
    );
    drop(read);
    db.close().await.unwrap();
}
#[tokio::test]
async fn global_edge_secondary_cleanup_preserves_direction_and_unrelated_properties() {
    const ZERO_PREFIX_ID: u64 = 0x0000_0000_0000_0001;
    const ASCII_PREFIX_ID: u64 = 0x4100_0000_0000_0001;
    const FF_PREFIX_ID: u64 = 0xFF00_0000_0000_0001;

    let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
        database: "search-global-edge-secondary-cleanup".to_string(),
    })
    .await
    .expect("db opens");
    let txn = db
        .inner_db()
        .begin(IsolationLevel::Snapshot)
        .expect("transaction starts");

    for (value, edge_id) in [
        ("", ZERO_PREFIX_ID),
        ("\0", ASCII_PREFIX_ID),
        ("a\0", FF_PREFIX_ID),
    ] {
        add_to_edge_equality_index(&txn, 1, 2, edge_id, "target", value)
            .expect("target edge equality row stages");
        add_to_edge_range_index_with_direction(
            &txn,
            1,
            2,
            edge_id,
            "target",
            value,
            RangeIndexDirection::Asc,
        )
        .await
        .expect("target ascending edge range row stages");
    }
    add_to_edge_equality_index(&txn, 1, 2, 7, "other", "a\0")
        .expect("unrelated edge equality row stages");
    add_to_edge_range_index_with_direction(&txn, 1, 2, 7, "other", "a\0", RangeIndexDirection::Asc)
        .await
        .expect("unrelated ascending edge range row stages");
    add_to_edge_range_index_with_direction(
        &txn,
        1,
        2,
        FF_PREFIX_ID,
        "target",
        "descending",
        RangeIndexDirection::Desc,
    )
    .await
    .expect("target descending edge range row stages");

    delete_edge_equality_index_entries_for_property(&txn, "target")
        .await
        .expect("directional equality cleanup succeeds");
    assert!(lookup_edges_out_by_equality(&txn, 1, "target", "\0")
        .await
        .expect("directional equality reads")
        .is_empty());
    assert!(
        lookup_global_edge_equality_index(&txn, "target", "\0")
            .await
            .expect("global equality reads")
            .contains(ASCII_PREFIX_ID),
        "directional cleanup must retain its existing global-lane contract"
    );
    delete_global_edge_equality_index_entries_for_property(&txn, "target")
        .await
        .expect("global equality cleanup succeeds");
    for value in ["", "\0", "a\0"] {
        assert!(lookup_global_edge_equality_index(&txn, "target", value)
            .await
            .expect("cleaned global equality reads")
            .is_empty());
    }
    assert!(lookup_global_edge_equality_index(&txn, "other", "a\0")
        .await
        .expect("unrelated global equality reads")
        .contains(7));

    delete_edge_range_index_entries_for_property_with_direction(
        &txn,
        "target",
        RangeIndexDirection::Asc,
    )
    .await
    .expect("directional ascending range cleanup succeeds");
    assert_eq!(
        scan_global_edge_range_index_all_with_direction_limited(
            &txn,
            "target",
            RangeIndexDirection::Asc,
            None,
        )
        .await
        .expect("global ascending range reads")
        .len(),
        3,
        "directional cleanup must retain its existing global-lane contract"
    );
    delete_global_edge_range_index_entries_for_property_with_direction(
        &txn,
        "target",
        RangeIndexDirection::Asc,
    )
    .await
    .expect("global ascending range cleanup succeeds");
    assert!(scan_global_edge_range_index_all_with_direction_limited(
        &txn,
        "target",
        RangeIndexDirection::Asc,
        None,
    )
    .await
    .expect("cleaned global ascending range reads")
    .is_empty());
    assert_eq!(
        scan_global_edge_range_index_all_with_direction_limited(
            &txn,
            "target",
            RangeIndexDirection::Desc,
            None,
        )
        .await
        .expect("opposite global range direction reads"),
        vec![FF_PREFIX_ID]
    );
    assert_eq!(
        scan_global_edge_range_index_all_with_direction_limited(
            &txn,
            "other",
            RangeIndexDirection::Asc,
            None,
        )
        .await
        .expect("unrelated global range reads"),
        vec![7]
    );
}

#[tokio::test]
async fn bulk_index_cleanup_and_global_label_removal_preserve_unrelated_rows() {
    let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
        database: "search-bulk-index-cleanup".to_string(),
    })
    .await
    .expect("db opens");
    let txn = db
        .inner_db()
        .begin(IsolationLevel::Snapshot)
        .expect("transaction starts");

    add_to_equality_index(&txn, "status", "active", 1).unwrap();
    add_to_equality_index(&txn, "other", "active", 2).unwrap();
    delete_equality_index_entries_for_property(&txn, "status")
        .await
        .unwrap();
    assert!(lookup_equality_index(&txn, "status", "active")
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        lookup_equality_index(&txn, "other", "active")
            .await
            .unwrap(),
        vec![2]
    );

    add_to_range_index(&txn, "score", "001", 1).await.unwrap();
    add_to_range_index_with_direction(&txn, "score", "002", 2, RangeIndexDirection::Desc)
        .await
        .unwrap();
    delete_range_index_entries_for_property_with_direction(&txn, "score", RangeIndexDirection::Asc)
        .await
        .unwrap();
    assert!(scan_range_index(&txn, RangeIndexDirection::Asc, "score")
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        scan_range_index(&txn, RangeIndexDirection::Desc, "score")
            .await
            .unwrap(),
        vec![2]
    );
    delete_range_index_entries_for_property_with_direction(
        &txn,
        "score",
        RangeIndexDirection::Desc,
    )
    .await
    .unwrap();
    assert!(scan_range_index(&txn, RangeIndexDirection::Desc, "score")
        .await
        .unwrap()
        .is_empty());

    add_to_edge_equality_index(&txn, 1, 2, 10, "status", "active").unwrap();
    add_to_edge_equality_index(&txn, 1, 3, 11, "other", "active").unwrap();
    delete_edge_equality_index_entries_for_property(&txn, "status")
        .await
        .unwrap();
    assert!(lookup_edges_out_by_equality(&txn, 1, "status", "active")
        .await
        .unwrap()
        .is_empty());
    assert!(lookup_global_edge_equality_index(&txn, "status", "active")
        .await
        .unwrap()
        .contains(10));
    assert!(lookup_global_edge_equality_index(&txn, "other", "active")
        .await
        .unwrap()
        .contains(11));

    add_to_global_edge_label_index(&txn, "FOLLOWS", 20).unwrap();
    add_to_global_edge_label_index(&txn, "FOLLOWS", 21).unwrap();
    remove_from_global_edge_label_index(&txn, "FOLLOWS", 20).unwrap();
    remove_from_global_edge_label_index(&txn, "FOLLOWS", 99).unwrap();
    assert_eq!(
        lookup_global_edge_label_index(&txn, "FOLLOWS")
            .await
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![21]
    );
}

#[tokio::test]
async fn edge_label_indexes_use_hashed_encoding_keys() {
    let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
        database: "search-edge-label-hashed-keys".to_string(),
    })
    .await
    .expect("db opens");
    let txn = db
        .inner_db()
        .begin(IsolationLevel::Snapshot)
        .expect("transaction starts");
    let label = label::LabelIdentity::new("FOLLOWS").unwrap();

    add_to_edge_label_index(&txn, 1, 2, "FOLLOWS").expect("neighbor index write succeeds");
    add_to_global_edge_label_index(&txn, "FOLLOWS", 99).expect("global label index write succeeds");

    let out_key = DataKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabelNeighbor(
            label::EdgeLabelNeighborKey::new(EdgeRangeDirection::Out, 1, label),
        )),
    }
    .to_bytes();
    let in_key = DataKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabelNeighbor(
            label::EdgeLabelNeighborKey::new(EdgeRangeDirection::In, 2, label),
        )),
    }
    .to_bytes();
    let global_key = DataKey::Data {
        scope: DataScope::LegacyUnscoped,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabel(label::EdgeLabelKey::new(
            label,
        ))),
    }
    .to_bytes();

    let mut expected_out_key = vec![0x03, 0x13, 0x00];
    expected_out_key.extend_from_slice(&1u64.to_be_bytes());
    label.encode_into(&mut expected_out_key);
    let mut expected_in_key = vec![0x03, 0x13, 0x01];
    expected_in_key.extend_from_slice(&2u64.to_be_bytes());
    label.encode_into(&mut expected_in_key);
    let mut expected_global_key = vec![0x03, 0x12];
    label.encode_into(&mut expected_global_key);

    assert_eq!(out_key.as_ref(), expected_out_key.as_slice());
    assert_eq!(in_key.as_ref(), expected_in_key.as_slice());
    assert_eq!(global_key.as_ref(), expected_global_key.as_slice());
    assert!(txn.get(&out_key).await.expect("out get succeeds").is_some());
    assert!(txn.get(&in_key).await.expect("in get succeeds").is_some());
    assert!(txn
        .get(&global_key)
        .await
        .expect("global get succeeds")
        .is_some());
    assert!(lookup_out_neighbors_by_label(&txn, 1, "FOLLOWS")
        .await
        .expect("out lookup succeeds")
        .contains(2));
    assert!(lookup_in_neighbors_by_label(&txn, 2, "FOLLOWS")
        .await
        .expect("in lookup succeeds")
        .contains(1));
    assert!(lookup_global_edge_label_index(&txn, "FOLLOWS")
        .await
        .expect("global lookup succeeds")
        .contains(99));
}

#[tokio::test]
async fn edge_label_indexes_are_tenant_scoped() {
    let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
        database: "search-edge-label-tenant-scoped".to_string(),
    })
    .await
    .expect("db opens");
    let txn = db
        .inner_db()
        .begin(IsolationLevel::Snapshot)
        .expect("transaction starts");
    let tenant_a =
        crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000A")
            .expect("valid tenant");
    let tenant_b =
        crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000B")
            .expect("valid tenant");
    let scope_a = DataScope::Tenant(tenant_a);
    let scope_b = DataScope::Tenant(tenant_b);

    add_to_edge_label_index_scoped(&txn, 1, 2, "FOLLOWS", scope_a)
        .expect("tenant neighbor index write succeeds");
    add_to_global_edge_label_index_scoped(&txn, "FOLLOWS", 99, scope_a)
        .expect("tenant global label index write succeeds");

    assert!(
        lookup_out_neighbors_by_label_scoped(&txn, 1, "FOLLOWS", scope_a)
            .await
            .expect("tenant a out lookup succeeds")
            .contains(2)
    );
    assert!(
        lookup_out_neighbors_by_label_scoped(&txn, 1, "FOLLOWS", scope_b)
            .await
            .expect("tenant b out lookup succeeds")
            .is_empty()
    );
    assert!(
        lookup_global_edge_label_index_scoped(&txn, "FOLLOWS", scope_a)
            .await
            .expect("tenant a global lookup succeeds")
            .contains(99)
    );
    assert!(
        lookup_global_edge_label_index_scoped(&txn, "FOLLOWS", scope_b)
            .await
            .expect("tenant b global lookup succeeds")
            .is_empty()
    );
}
