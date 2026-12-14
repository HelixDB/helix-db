use bytes::Bytes;
use helix_ast::value::PropertyValue as AstPropertyValue;
use helix_planner::context;
use slatedb::IsolationLevel;

use super::super::super::test_support;
use super::*;

impl ExecutionContext<'_> {
    async fn set_node_property(
        &self,
        txn: &impl crate::transaction::Mutation,
        node_id: u64,
        property: Property,
        index_context: &mut MutationIndexContext,
    ) -> Result<()> {
        let key = self.storage_key(keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(
            node_id,
        )));
        let observed = txn
            .get(&key)
            .await?
            .map(|encoded| {
                CanonicalPropertyRow::decode_with_budget(encoded, self.row_memory.as_ref())
            })
            .transpose()?;
        let _ = self
            .set_node_property_observed(txn, node_id, property, observed, index_context)
            .await?;
        index_context.flush_topology(txn)?;
        Ok(())
    }

    async fn remove_node_property(
        &self,
        txn: &impl crate::transaction::Mutation,
        node_id: u64,
        name: &ir::NonEmptyString,
        index_context: &mut MutationIndexContext,
    ) -> Result<()> {
        let key = self.storage_key(keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(
            node_id,
        )));
        let observed = txn
            .get(&key)
            .await?
            .map(|encoded| {
                CanonicalPropertyRow::decode_with_budget(encoded, self.row_memory.as_ref())
            })
            .transpose()?;
        let _ = self
            .remove_node_property_observed(txn, node_id, name, observed, index_context)
            .await?;
        Ok(())
    }
}

async fn all_rows(db: &HelixDB) -> BTreeMap<Bytes, Bytes> {
    let mut scan = db.inner_db().scan(..).await.unwrap();
    let mut rows = BTreeMap::new();
    while let Some(row) = scan.next().await.unwrap() {
        rows.insert(row.key, row.value);
    }
    rows
}

/// One membership row a cascade delete changes.
#[derive(Debug, Clone, Copy)]
enum CorruptRow {
    NodeLabel,
    EdgePair,
    EdgeLabelOut,
    EdgeLabelIn,
    GlobalEdgeLabel,
    Adjacency,
    NodeEquality,
    EdgeEquality,
}

/// What a cascade delete does when one of its rows was corrupted outside
/// Helix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CascadeOutcome {
    /// The delete only stages a removal delta for the row, which never
    /// reads it: every record goes and the delta commits.
    Deletes,
    /// The delete reads the row to find incident edges, so it fails
    /// closed and writes nothing.
    RejectsOnRead,
}

/// A membership row corrupted outside Helix never fails a memtable flush.
///
/// Staging a removal never reads the row it changes, so a cascade delete
/// commits unless it reads the corrupt row itself, in which case it
/// rejects without writing anything. Either way the next flush builds.
#[tokio::test]
async fn cascade_delete_over_a_corrupt_row_is_atomic_and_never_fails_a_flush() {
    for (corrupt, expected) in [
        (None, CascadeOutcome::Deletes),
        (Some(CorruptRow::NodeLabel), CascadeOutcome::Deletes),
        (Some(CorruptRow::EdgePair), CascadeOutcome::RejectsOnRead),
        (Some(CorruptRow::EdgeLabelOut), CascadeOutcome::Deletes),
        (Some(CorruptRow::EdgeLabelIn), CascadeOutcome::Deletes),
        (Some(CorruptRow::GlobalEdgeLabel), CascadeOutcome::Deletes),
        (Some(CorruptRow::Adjacency), CascadeOutcome::RejectsOnRead),
        (Some(CorruptRow::NodeEquality), CascadeOutcome::Deletes),
        (Some(CorruptRow::EdgeEquality), CascadeOutcome::Deletes),
    ] {
        cascade_delete_over_a_corrupt_row(corrupt, expected).await;
    }
}

async fn cascade_delete_over_a_corrupt_row(corrupt: Option<CorruptRow>, expected: CascadeOutcome) {
    let scope = keys::scope::DataScope::LegacyUnscoped;
    let config =
        test_support::in_memory_config(&format!("mutation-corrupt-cascade-delete-{corrupt:?}"))
            .with_equality_index("User", "status")
            .with_edge_equality_index("FOLLOWS", "status");
    let db = test_support::open_db_with_config(config).await;
    let target = test_support::add_node_with_properties(
        &db,
        "User",
        vec![("status", AstPropertyValue::from("shared"))],
    )
    .await;
    let neighbor = test_support::add_node_with_properties(
        &db,
        "User",
        vec![("status", AstPropertyValue::from("shared"))],
    )
    .await;
    let outgoing = test_support::add_edge_with_properties(
        &db,
        target,
        neighbor,
        "FOLLOWS",
        vec![("status", AstPropertyValue::from("shared"))],
    )
    .await;
    let incoming = test_support::add_edge_with_properties(
        &db,
        neighbor,
        target,
        "FOLLOWS",
        vec![("status", AstPropertyValue::from("shared"))],
    )
    .await;

    let handles = db.active_index_handles_loaded(scope);
    let node_equality = handles
        .iter()
        .find(|handle| {
            handle.secondary_definition().is_some_and(|definition| {
                definition.element_kind() == crate::index_lifecycle::IndexElementKind::Node
            })
        })
        .expect("the node equality generation is active");
    let edge_equality = handles
        .iter()
        .find(|handle| {
            handle.secondary_definition().is_some_and(|definition| {
                definition.element_kind() == crate::index_lifecycle::IndexElementKind::Edge
            })
        })
        .expect("the edge equality generation is active");
    let corrupt_key = corrupt.map(|row| match row {
        CorruptRow::NodeLabel => super::super::topology::node_label_key(scope, "User"),
        CorruptRow::EdgePair => super::super::topology::edge_pair_key(scope, target, neighbor),
        CorruptRow::EdgeLabelOut => super::super::topology::edge_label_neighbor_key(
            scope,
            crate::encoding::indexes::EdgeDirection::Out,
            target,
            "FOLLOWS",
        ),
        CorruptRow::EdgeLabelIn => super::super::topology::edge_label_neighbor_key(
            scope,
            crate::encoding::indexes::EdgeDirection::In,
            target,
            "FOLLOWS",
        ),
        CorruptRow::GlobalEdgeLabel => {
            super::super::topology::global_edge_label_key(scope, "FOLLOWS")
        }
        CorruptRow::Adjacency => keys::DataKey::Data {
            scope,
            kind: keys::DataKeyKind::Adjacency(keys::AdjacencyKey::new(target)),
        }
        .to_bytes(),
        CorruptRow::NodeEquality => {
            crate::index_lifecycle::secondary::equality_bitmap_key_for_test(node_equality, "shared")
        }
        CorruptRow::EdgeEquality => {
            crate::index_lifecycle::secondary::equality_bitmap_key_for_test(edge_equality, "shared")
        }
    });
    let node_key = keys::DataKey::Data {
        scope,
        kind: keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(target)),
    }
    .to_bytes();
    let outgoing_key = keys::DataKey::Data {
        scope,
        kind: keys::DataKeyKind::EdgePropertyById(keys::EdgePropertyByIdKey::new(outgoing)),
    }
    .to_bytes();
    let incoming_key = keys::DataKey::Data {
        scope,
        kind: keys::DataKeyKind::EdgePropertyById(keys::EdgePropertyByIdKey::new(incoming)),
    }
    .to_bytes();
    let node_param = test_support::name("node");
    let access_id = exec::ExecStepId::new(1).unwrap();
    let drop_node = test_support::executable(
        ir::PlanKind::Write,
        vec![
            test_support::step(
                1,
                Vec::new(),
                exec::ExecOp::Access {
                    plan: Box::new(exec::ExecAccessPlan::Node(
                        exec::ExecNodeAccessPlan::FromParam {
                            param: node_param.clone(),
                        },
                    )),
                },
            ),
            test_support::step(
                2,
                vec![access_id],
                exec::ExecOp::Mutation {
                    plan: exec::ExecMutationPlan::Drop,
                },
            ),
        ],
        2,
    );

    let memtable = slatedb::config::FlushOptions {
        flush_type: slatedb::config::FlushType::MemTable,
    };
    // Corrupt the row outside Helix and flush it below the next memtable.
    async {
        let Some(key) = &corrupt_key else {
            return;
        };
        assert!(
            db.inner_db().get(key).await.unwrap().is_some(),
            "{corrupt:?} fixture row exists"
        );
        db.inner_db()
            .put(key, Bytes::from_static(b"corrupt-membership-row"))
            .await
            .unwrap();
        db.inner_db()
            .flush_with_options(memtable.clone())
            .await
            .unwrap();
    }
    .await;
    let before = all_rows(&db).await;
    let outcome = db
        .execute(
            &drop_node,
            context::ParamBindings::default()
                .with_value(node_param, AstPropertyValue::I64(target as i64)),
        )
        .await
        .map(drop);
    match (expected, outcome) {
        (CascadeOutcome::Deletes, Ok(_)) => {}
        (CascadeOutcome::RejectsOnRead, Err(_)) => {
            assert_eq!(all_rows(&db).await, before, "{corrupt:?}");
        }
        (expected, outcome) => panic!("{corrupt:?}: expected {expected:?}, got {outcome:?}"),
    }
    for record_key in [&node_key, &outgoing_key, &incoming_key] {
        assert_eq!(
            db.inner_db().get(record_key).await.unwrap().is_none(),
            expected == CascadeOutcome::Deletes,
            "{corrupt:?}"
        );
    }
    db.inner_db()
        .flush_with_options(memtable)
        .await
        .unwrap_or_else(|error| panic!("{corrupt:?} failed a memtable flush: {error}"));
    db.close().await.unwrap();
}

#[tokio::test]
async fn label_updates_validate_values_and_move_label_indexes() {
    let db = test_support::open_db("mutation-node-label-updates").await;
    let node_id = test_support::add_user(&db, "alice").await;
    let context = ExecutionContext::new(&db, context::ParamBindings::default());
    let mut index_context = MutationIndexContext::for_configured_index_test();
    let txn = db
        .inner_db()
        .begin(IsolationLevel::Snapshot)
        .expect("snapshot transaction begins");
    let key = context.storage_key(keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(
        node_id,
    )));
    let encoded_before = txn
        .get(&key)
        .await
        .expect("node row reads")
        .expect("node row exists");
    let error = context
        .set_node_property(
            &txn,
            node_id,
            Property::new("$label", DbPropertyValue::I64(7)),
            &mut index_context,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("require a string value"));

    context
        .set_node_property(
            &txn,
            node_id,
            Property::string("$label", "User"),
            &mut index_context,
        )
        .await
        .expect("setting the same label preserves indexes");
    assert_eq!(
        txn.get(&key).await.expect("node row re-reads"),
        Some(encoded_before),
        "a no-op set retains the exact canonical bytes"
    );
    assert!(
        index_context
            .finalize_queued(
                u64::MAX,
                crate::config::SearchIndexBackfillLimits::default().active_text_mutation(),
            )
            .unwrap()
            .is_empty(),
        "a no-op set creates no downstream text work"
    );
    context
        .set_node_property(
            &txn,
            node_id,
            Property::string("$label", "Admin"),
            &mut index_context,
        )
        .await
        .expect("changing the label moves indexes");
    assert!(
        index_context
            .finalize_queued(
                u64::MAX,
                crate::config::SearchIndexBackfillLimits::default().active_text_mutation(),
            )
            .unwrap()
            .is_empty(),
        "an empty text catalog queues no operation"
    );

    assert!(crate::search::lookup_node_label_index_scoped(
        &txn,
        "User",
        crate::encoding::keys::scope::DataScope::LegacyUnscoped,
    )
    .await
    .unwrap()
    .is_empty());
    assert_eq!(
        crate::search::lookup_node_label_index_scoped(
            &txn,
            "Admin",
            crate::encoding::keys::scope::DataScope::LegacyUnscoped,
        )
        .await
        .unwrap()
        .iter()
        .collect::<Vec<_>>(),
        vec![node_id]
    );

    context
        .remove_node_property(
            &txn,
            node_id,
            &test_support::name("missing"),
            &mut index_context,
        )
        .await
        .expect("removing an absent node property is idempotent");
}

#[tokio::test]
async fn deleting_a_node_removes_incoming_edges_and_missing_deletes_are_idempotent() {
    let db = test_support::open_db("mutation-delete-node-incoming-edge").await;
    let from = test_support::add_user(&db, "alice").await;
    let to = test_support::add_user(&db, "bob").await;
    let edge_id = test_support::add_edge(&db, from, to, "FOLLOWS").await;
    let context = ExecutionContext::new(&db, context::ParamBindings::default());
    let mut index_context = MutationIndexContext::for_configured_index_test();
    let txn = db
        .inner_db()
        .begin(IsolationLevel::Snapshot)
        .expect("snapshot transaction begins");
    context
        .delete_elements::<HelixDbError>(&txn, &[], &[to], |_| Ok(()), &mut index_context)
        .await
        .expect("target node and incoming edge are deleted");
    assert_eq!(
        crate::search::get_edge_endpoints(&txn, edge_id)
            .await
            .unwrap(),
        None
    );
    assert!(txn
        .get(
            &context.storage_key(keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(
                to
            )))
        )
        .await
        .unwrap()
        .is_none());

    context
        .delete_elements::<HelixDbError>(&txn, &[], &[99], |_| Ok(()), &mut index_context)
        .await
        .expect("deleting a missing node is idempotent");
}

#[tokio::test]
async fn node_targets_and_existence_checks_cover_reader_and_transaction_storage() {
    let db = test_support::open_db("mutation-node-targets-and-existence").await;
    let alice = test_support::add_user(&db, "alice").await;
    let bob = test_support::add_user(&db, "bob").await;
    let context = ExecutionContext::new(&db, context::ParamBindings::default());

    assert_eq!(
        context
            .node_targets(&ir::NodeTargetPlan::All)
            .await
            .unwrap(),
        vec![alice, bob]
    );
    let node_key = |node_id| {
        context.storage_key(keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(
            node_id,
        )))
    };
    assert!(context
        .get_raw(&node_key(alice))
        .await
        .expect("reader reads existing node")
        .is_some());
    assert!(context.get_raw(&node_key(99)).await.unwrap().is_none());

    let txn = db
        .inner_db()
        .begin(IsolationLevel::Snapshot)
        .expect("snapshot transaction begins");
    assert!(txn
        .get(&node_key(bob))
        .await
        .expect("transaction reads existing node")
        .is_some());
    assert!(txn.get(&node_key(99)).await.unwrap().is_none());
}
