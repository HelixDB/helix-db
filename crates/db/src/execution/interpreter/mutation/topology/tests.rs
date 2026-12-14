use std::sync::Arc;

use slatedb::object_store::memory::InMemory;
use slatedb::{Db, IsolationLevel};

use super::*;

async fn database(name: &str) -> Db {
    let db = Db::builder(
        format!("topology-mutation-runtime/{name}"),
        Arc::new(InMemory::new()),
    )
    .with_merge_operator(Arc::new(crate::merge_operator::HelixMergeOperator::new()))
    .build()
    .await
    .expect("topology test database opens");
    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .expect("topology test database bootstraps storage metadata");
    db
}

async fn transaction(name: &str) -> DbTransaction {
    database(name)
        .await
        .begin(IsolationLevel::SerializableSnapshot)
        .expect("topology test transaction opens")
}

#[derive(Debug, Clone, Copy)]
enum RaceRow {
    NodeLabel(&'static str),
    OutAdjacency(u64),
}

impl RaceRow {
    fn stage(
        self,
        runtime: &mut TopologyMutationRuntime,
        scope: DataScope,
        id: u64,
        mutation: MembershipMutation,
    ) {
        match (self, mutation) {
            (Self::NodeLabel(label), MembershipMutation::Present) => {
                runtime.add_node_label(scope, label, id).unwrap();
            }
            (Self::NodeLabel(label), MembershipMutation::Absent) => {
                runtime.remove_node_label(scope, label, id).unwrap();
            }
            (Self::OutAdjacency(node), MembershipMutation::Present) => {
                runtime
                    .add_adjacency(scope, node, id, helix_planner::ir::ExpandDirection::Out)
                    .unwrap();
            }
            (Self::OutAdjacency(node), MembershipMutation::Absent) => {
                runtime
                    .remove_adjacency(scope, node, id, helix_planner::ir::ExpandDirection::Out)
                    .unwrap();
            }
        }
    }

    async fn ids(self, db: &Db, scope: DataScope) -> Vec<u64> {
        match self {
            Self::NodeLabel(label) => db
                .get(node_label_key(scope, label))
                .await
                .unwrap()
                .map(|value| {
                    secondary::SecondaryEqualityValue::decode(&value)
                        .unwrap()
                        .into_ids()
                        .iter()
                        .collect()
                })
                .unwrap_or_default(),
            Self::OutAdjacency(node) => db
                .get(
                    DataKey::Data {
                        scope,
                        kind: DataKeyKind::Adjacency(AdjacencyKey::new(node)),
                    }
                    .to_bytes(),
                )
                .await
                .unwrap()
                .map(|value| edges::decode_edges(&value).unwrap().iter_out().collect())
                .unwrap_or_default(),
        }
    }
}

fn stage_linked_event(
    runtime: &mut TopologyMutationRuntime,
    scope: DataScope,
    parent_id: u64,
    event_id: u64,
    edge_id: u64,
    (node_label, edge_label): (&str, &str),
    mutation: MembershipMutation,
) {
    match mutation {
        MembershipMutation::Present => {
            runtime.add_node_label(scope, node_label, event_id).unwrap();
            runtime
                .add_edge_pair(scope, parent_id, event_id, edge_id)
                .unwrap();
            runtime
                .add_edge_label(scope, parent_id, event_id, edge_label, edge_id)
                .unwrap();
            runtime
                .add_adjacency(
                    scope,
                    parent_id,
                    event_id,
                    helix_planner::ir::ExpandDirection::Out,
                )
                .unwrap();
            runtime
                .add_adjacency(
                    scope,
                    event_id,
                    parent_id,
                    helix_planner::ir::ExpandDirection::In,
                )
                .unwrap();
        }
        MembershipMutation::Absent => {
            runtime
                .remove_node_label(scope, node_label, event_id)
                .unwrap();
            runtime
                .remove_edge_pair(scope, parent_id, event_id, edge_id)
                .unwrap();
            runtime
                .remove_global_edge_label(scope, edge_label, edge_id)
                .unwrap();
            runtime
                .remove_edge_label_neighbors(scope, parent_id, event_id, edge_label)
                .unwrap();
            runtime
                .remove_adjacency(
                    scope,
                    parent_id,
                    event_id,
                    helix_planner::ir::ExpandDirection::Out,
                )
                .unwrap();
            runtime
                .remove_adjacency(
                    scope,
                    event_id,
                    parent_id,
                    helix_planner::ir::ExpandDirection::In,
                )
                .unwrap();
        }
    }
}

/// A row corrupted outside Helix never blocks a write or a memtable flush.
///
/// Staging never reads the stored row, so the delta commits. The corrupt
/// base is already in L0, so the flushed memtable holds only the delta and
/// its L0 table builds; reads that resolve the row fail closed instead.
#[tokio::test]
async fn corrupt_stored_topology_rows_never_fail_a_flush() {
    let scope = DataScope::LegacyUnscoped;
    for row in [
        "node-label",
        "edge-pair",
        "edge-neighbor-out",
        "edge-neighbor-in",
        "global-edge-label",
        "adjacency",
    ] {
        let db = database(&format!("corrupt-{row}")).await;
        let key = match row {
            "node-label" => node_label_key(scope, "Corrupt"),
            "edge-pair" => edge_pair_key(scope, 10, 11),
            "edge-neighbor-out" => {
                edge_label_neighbor_key(scope, EdgeDirection::Out, 10, "CORRUPT")
            }
            "edge-neighbor-in" => edge_label_neighbor_key(scope, EdgeDirection::In, 11, "CORRUPT"),
            "global-edge-label" => global_edge_label_key(scope, "CORRUPT"),
            "adjacency" => DataKey::Data {
                scope,
                kind: DataKeyKind::Adjacency(AdjacencyKey::new(10)),
            }
            .to_bytes(),
            _ => unreachable!("the fixture lists every topology row"),
        };
        let corrupt = Bytes::from_static(b"corrupt-topology-value");
        let validated = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        assert!(
            crate::transaction::Mutation::put(&validated, &key, &corrupt).is_err(),
            "{row}"
        );
        drop(validated);
        db.put(&key, corrupt.clone()).await.unwrap();
        let memtable = slatedb::config::FlushOptions {
            flush_type: slatedb::config::FlushType::MemTable,
        };
        db.flush_with_options(memtable.clone()).await.unwrap();

        let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let mut runtime = TopologyMutationRuntime::default();
        match row {
            "node-label" => runtime.remove_node_label(scope, "Corrupt", 1).unwrap(),
            "edge-pair" => runtime.remove_edge_pair(scope, 10, 11, 1).unwrap(),
            "edge-neighbor-out" | "edge-neighbor-in" => runtime
                .remove_edge_label_neighbors(scope, 10, 11, "CORRUPT")
                .unwrap(),
            "global-edge-label" => runtime
                .remove_global_edge_label(scope, "CORRUPT", 1)
                .unwrap(),
            "adjacency" => runtime
                .remove_adjacency(scope, 10, 11, helix_planner::ir::ExpandDirection::Out)
                .unwrap(),
            _ => unreachable!("the fixture lists every topology row"),
        }
        runtime.prepare(&transaction).unwrap();
        runtime.consume_prepared().unwrap();
        assert!(transaction.get(&key).await.is_err(), "{row}");
        transaction.commit().await.unwrap();
        db.flush_with_options(memtable.clone()).await.unwrap();
        assert!(db.get(&key).await.is_err(), "{row}");

        // The database keeps accepting and flushing writes.
        let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let mut runtime = TopologyMutationRuntime::default();
        runtime.add_node_label(scope, "Healthy", 2).unwrap();
        runtime.prepare(&transaction).unwrap();
        runtime.consume_prepared().unwrap();
        transaction.commit().await.unwrap();
        db.flush_with_options(memtable).await.unwrap();
        assert!(db
            .get(node_label_key(scope, "Healthy"))
            .await
            .unwrap()
            .is_some());
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn concurrent_add_only_rows_commit_and_preserve_every_topology_membership() {
    let facade = crate::HelixDB::open(crate::HelixDbSource::InMemory {
        database: "concurrent-add-only-default".to_string(),
    })
    .await
    .unwrap();
    let db = facade.inner_db();
    let scope = DataScope::LegacyUnscoped;
    let left = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    let right = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    let mut left_runtime = TopologyMutationRuntime::default();
    let mut right_runtime = TopologyMutationRuntime::default();

    left_runtime.add_node_label(scope, "User", 1).unwrap();
    right_runtime.add_node_label(scope, "User", 2).unwrap();
    left_runtime.add_edge_pair(scope, 10, 20, 100).unwrap();
    right_runtime.add_edge_pair(scope, 10, 20, 101).unwrap();
    left_runtime
        .add_edge_label(scope, 1, 9, "FOLLOWS", 100)
        .unwrap();
    right_runtime
        .add_edge_label(scope, 1, 10, "FOLLOWS", 101)
        .unwrap();
    left_runtime
        .add_edge_label(scope, 11, 2, "FOLLOWS", 102)
        .unwrap();
    right_runtime
        .add_edge_label(scope, 12, 2, "FOLLOWS", 103)
        .unwrap();
    left_runtime
        .add_adjacency(scope, 50, 60, helix_planner::ir::ExpandDirection::Both)
        .unwrap();
    right_runtime
        .add_adjacency(scope, 50, 61, helix_planner::ir::ExpandDirection::Both)
        .unwrap();

    left_runtime.prepare(&left).unwrap();
    right_runtime.prepare(&right).unwrap();
    left_runtime.consume_prepared().unwrap();
    right_runtime.consume_prepared().unwrap();
    left.commit().await.unwrap();
    right.commit().await.unwrap();

    let bitmap_ids = |key| async {
        secondary::SecondaryEqualityValue::decode(
            &db.get(key).await.unwrap().expect("topology bitmap exists"),
        )
        .unwrap()
        .into_ids()
        .iter()
        .collect::<Vec<_>>()
    };
    assert_eq!(bitmap_ids(node_label_key(scope, "User")).await, vec![1, 2]);
    assert_eq!(
        bitmap_ids(edge_pair_key(scope, 10, 20)).await,
        vec![100, 101]
    );
    assert_eq!(
        bitmap_ids(edge_label_neighbor_key(
            scope,
            EdgeDirection::Out,
            1,
            "FOLLOWS",
        ))
        .await,
        vec![9, 10]
    );
    assert_eq!(
        bitmap_ids(edge_label_neighbor_key(
            scope,
            EdgeDirection::In,
            2,
            "FOLLOWS",
        ))
        .await,
        vec![11, 12]
    );
    assert_eq!(
        bitmap_ids(global_edge_label_key(scope, "FOLLOWS")).await,
        vec![100, 101, 102, 103]
    );
    let adjacency = edges::decode_edges(
        &db.get(
            DataKey::Data {
                scope,
                kind: DataKeyKind::Adjacency(AdjacencyKey::new(50)),
            }
            .to_bytes(),
        )
        .await
        .unwrap()
        .expect("adjacency row exists"),
    )
    .unwrap();
    assert_eq!(adjacency.iter_out().collect::<Vec<_>>(), vec![60, 61]);
    assert_eq!(adjacency.iter_in().collect::<Vec<_>>(), vec![60, 61]);
    facade.close().await.unwrap();
}

#[tokio::test]
async fn default_startup_disjoint_topology_commits_without_retries() {
    for (left_present, right_present) in [(true, true), (false, false), (true, false)] {
        for left_first in [false, true] {
            let facade = crate::HelixDB::open(crate::HelixDbSource::InMemory {
                database: format!("default-topology-{left_present}-{right_present}-{left_first}"),
            })
            .await
            .unwrap();
            let db = facade.inner_db();
            for scope in [
                DataScope::LegacyUnscoped,
                DataScope::Tenant(crate::encoding::keys::scope::TenantId::from_u128(42)),
            ] {
                for row in [RaceRow::NodeLabel("Event"), RaceRow::OutAdjacency(100)] {
                    let seed = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
                    let mut runtime = TopologyMutationRuntime::default();
                    for (id, present) in [(1, left_present), (2, right_present)] {
                        if !present {
                            row.stage(&mut runtime, scope, id, MembershipMutation::Present);
                        }
                    }
                    runtime.prepare(&seed).unwrap();
                    runtime.consume_prepared().unwrap();
                    seed.commit().await.unwrap();

                    // Both snapshots and both preparations precede either commit. No facade
                    // retry loop can turn a false conflict into a passing test.
                    let left = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
                    let right = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
                    for (txn, id, present) in [(&left, 1, left_present), (&right, 2, right_present)]
                    {
                        let mut runtime = TopologyMutationRuntime::default();
                        row.stage(
                            &mut runtime,
                            scope,
                            id,
                            if present {
                                MembershipMutation::Present
                            } else {
                                MembershipMutation::Absent
                            },
                        );
                        runtime.prepare(txn).unwrap();
                        runtime.consume_prepared().unwrap();
                    }
                    let (first, second) = if left_first {
                        (left, right)
                    } else {
                        (right, left)
                    };
                    first.commit().await.unwrap();
                    second
                        .commit()
                        .await
                        .expect("disjoint members must not conflict");
                    let expected = [(1, left_present), (2, right_present)]
                        .into_iter()
                        .filter_map(|(id, present)| present.then_some(id))
                        .collect::<Vec<_>>();
                    assert_eq!(row.ids(&db, scope).await, expected);
                }
            }
            facade.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn default_membership_writes_keep_explicit_row_and_range_conflicts() {
    for range_read in [false, true] {
        let facade = crate::HelixDB::open(crate::HelixDbSource::InMemory {
            database: format!("default-membership-observations-{range_read}"),
        })
        .await
        .unwrap();
        let db = facade.inner_db();
        let scope = DataScope::LegacyUnscoped;
        let key = node_label_key(scope, "Event");
        let observed = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let concurrent = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        if range_read {
            let mut rows = observed.scan(key.clone()..=key.clone()).await.unwrap();
            assert!(rows.next().await.unwrap().is_none());
        } else {
            assert!(observed.get(&key).await.unwrap().is_none());
        }
        for (txn, id) in [(&observed, 1), (&concurrent, 2)] {
            let mut runtime = TopologyMutationRuntime::default();
            runtime.add_node_label(scope, "Event", id).unwrap();
            runtime.prepare(txn).unwrap();
            runtime.consume_prepared().unwrap();
        }
        concurrent.commit().await.unwrap();
        assert_eq!(
            observed.commit().await.unwrap_err().kind(),
            slatedb::ErrorKind::Transaction
        );
        assert_eq!(RaceRow::NodeLabel("Event").ids(&db, scope).await, vec![2]);
        facade.close().await.unwrap();
    }
}

#[tokio::test]
async fn topology_insert_remove_races_on_disjoint_members_commit_in_both_orders() {
    let db = database("insert-remove-races").await;
    let scope = DataScope::LegacyUnscoped;
    let cases = [
        (RaceRow::NodeLabel("insert-first"), true),
        (RaceRow::NodeLabel("remove-first"), false),
        (RaceRow::OutAdjacency(100), true),
        (RaceRow::OutAdjacency(101), false),
    ];

    for (row, insert_commits_first) in cases {
        let seed = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let mut seed_runtime = TopologyMutationRuntime::default();
        row.stage(&mut seed_runtime, scope, 1, MembershipMutation::Present);
        seed_runtime.prepare(&seed).unwrap();
        seed_runtime.consume_prepared().unwrap();
        seed.commit().await.unwrap();

        let insert = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let remove = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let mut insert_runtime = TopologyMutationRuntime::default();
        row.stage(&mut insert_runtime, scope, 2, MembershipMutation::Present);
        insert_runtime.prepare(&insert).unwrap();
        insert_runtime.consume_prepared().unwrap();
        let mut remove_runtime = TopologyMutationRuntime::default();
        row.stage(&mut remove_runtime, scope, 1, MembershipMutation::Absent);
        remove_runtime.prepare(&remove).unwrap();
        remove_runtime.consume_prepared().unwrap();

        if insert_commits_first {
            insert.commit().await.unwrap();
            remove.commit().await.unwrap();
        } else {
            remove.commit().await.unwrap();
            insert.commit().await.unwrap();
        }
        assert_eq!(row.ids(&db, scope).await, vec![2]);
    }

    db.close().await.unwrap();
}

#[tokio::test]
async fn incoming_and_outgoing_tokens_do_not_alias_at_the_id_boundary() {
    const NODE: u64 = 300;
    const NEIGHBOR: u64 = u64::MAX;

    for outgoing_commits_first in [false, true] {
        let db = database(&format!(
            "adjacency-direction-token-boundary-{outgoing_commits_first}"
        ))
        .await;
        let scope = DataScope::LegacyUnscoped;
        let seed = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let mut seed_runtime = TopologyMutationRuntime::default();
        seed_runtime
            .add_adjacency(
                scope,
                NODE,
                NEIGHBOR,
                helix_planner::ir::ExpandDirection::In,
            )
            .unwrap();
        seed_runtime.prepare(&seed).unwrap();
        seed_runtime.consume_prepared().unwrap();
        seed.commit().await.unwrap();

        let outgoing = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let incoming = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let mut outgoing_runtime = TopologyMutationRuntime::default();
        outgoing_runtime
            .add_adjacency(
                scope,
                NODE,
                NEIGHBOR,
                helix_planner::ir::ExpandDirection::Out,
            )
            .unwrap();
        outgoing_runtime.prepare(&outgoing).unwrap();
        outgoing_runtime.consume_prepared().unwrap();
        let mut incoming_runtime = TopologyMutationRuntime::default();
        incoming_runtime
            .remove_adjacency(
                scope,
                NODE,
                NEIGHBOR,
                helix_planner::ir::ExpandDirection::In,
            )
            .unwrap();
        incoming_runtime.prepare(&incoming).unwrap();
        incoming_runtime.consume_prepared().unwrap();

        if outgoing_commits_first {
            outgoing.commit().await.unwrap();
            incoming.commit().await.unwrap();
        } else {
            incoming.commit().await.unwrap();
            outgoing.commit().await.unwrap();
        }

        let adjacency = edges::decode_edges(
            &db.get(
                DataKey::Data {
                    scope,
                    kind: DataKeyKind::Adjacency(AdjacencyKey::new(NODE)),
                }
                .to_bytes(),
            )
            .await
            .unwrap()
            .expect("adjacency row remains present"),
        )
        .unwrap();
        assert_eq!(adjacency.iter_out().collect::<Vec<_>>(), vec![NEIGHBOR]);
        assert_eq!(adjacency.iter_in().collect::<Vec<_>>(), Vec::<u64>::new());
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn topology_insert_remove_races_on_same_member_conflict_in_both_orders() {
    let db = database("same-member-insert-remove-races").await;
    let scope = DataScope::LegacyUnscoped;
    let cases = [
        (RaceRow::NodeLabel("insert-first"), true),
        (RaceRow::NodeLabel("remove-first"), false),
        (RaceRow::OutAdjacency(200), true),
        (RaceRow::OutAdjacency(201), false),
    ];

    for (row, insert_commits_first) in cases {
        let seed = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let mut seed_runtime = TopologyMutationRuntime::default();
        row.stage(&mut seed_runtime, scope, 1, MembershipMutation::Present);
        seed_runtime.prepare(&seed).unwrap();
        seed_runtime.consume_prepared().unwrap();
        seed.commit().await.unwrap();

        let insert = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let remove = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let mut insert_runtime = TopologyMutationRuntime::default();
        row.stage(&mut insert_runtime, scope, 1, MembershipMutation::Present);
        insert_runtime.prepare(&insert).unwrap();
        insert_runtime.consume_prepared().unwrap();
        let mut remove_runtime = TopologyMutationRuntime::default();
        row.stage(&mut remove_runtime, scope, 1, MembershipMutation::Absent);
        remove_runtime.prepare(&remove).unwrap();
        remove_runtime.consume_prepared().unwrap();

        if insert_commits_first {
            insert.commit().await.unwrap();
            let error = remove.commit().await.expect_err("remove must conflict");
            assert_eq!(error.kind(), slatedb::ErrorKind::Transaction);
            assert_eq!(row.ids(&db, scope).await, vec![1]);
        } else {
            remove.commit().await.unwrap();
            let error = insert.commit().await.expect_err("insert must conflict");
            assert_eq!(error.kind(), slatedb::ErrorKind::Transaction);
            assert_eq!(row.ids(&db, scope).await, Vec::<u64>::new());
        }
    }

    db.close().await.unwrap();
}

#[tokio::test]
async fn linked_event_insert_and_expiry_preserve_every_shared_topology_row() {
    let db = database("linked-event-insert-expiry-races").await;
    let scope = DataScope::LegacyUnscoped;

    for (case, insert_commits_first) in [(0_u64, false), (1, true)] {
        let parent_id = 1_000 + case * 100;
        let expired_event_id = parent_id + 1;
        let inserted_event_id = parent_id + 2;
        let expired_edge_id = parent_id + 10;
        let inserted_edge_id = parent_id + 11;
        let node_label = format!("Event-{case}");
        let edge_label = format!("HAS_EVENT-{case}");

        let seed = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let mut seed_runtime = TopologyMutationRuntime::default();
        stage_linked_event(
            &mut seed_runtime,
            scope,
            parent_id,
            expired_event_id,
            expired_edge_id,
            (&node_label, &edge_label),
            MembershipMutation::Present,
        );
        seed_runtime.prepare(&seed).unwrap();
        seed_runtime.consume_prepared().unwrap();
        seed.commit().await.unwrap();

        let insert = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let remove = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
        let mut insert_runtime = TopologyMutationRuntime::default();
        stage_linked_event(
            &mut insert_runtime,
            scope,
            parent_id,
            inserted_event_id,
            inserted_edge_id,
            (&node_label, &edge_label),
            MembershipMutation::Present,
        );
        insert_runtime.prepare(&insert).unwrap();
        insert_runtime.consume_prepared().unwrap();
        let mut remove_runtime = TopologyMutationRuntime::default();
        stage_linked_event(
            &mut remove_runtime,
            scope,
            parent_id,
            expired_event_id,
            expired_edge_id,
            (&node_label, &edge_label),
            MembershipMutation::Absent,
        );
        remove_runtime.prepare(&remove).unwrap();
        remove_runtime.consume_prepared().unwrap();

        if insert_commits_first {
            insert.commit().await.unwrap();
            remove.commit().await.unwrap();
        } else {
            remove.commit().await.unwrap();
            insert.commit().await.unwrap();
        }

        let bitmap_ids = |key| async {
            db.get(key)
                .await
                .unwrap()
                .map(|value| {
                    secondary::SecondaryEqualityValue::decode(&value)
                        .unwrap()
                        .into_ids()
                        .iter()
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default()
        };
        assert_eq!(
            bitmap_ids(node_label_key(scope, &node_label)).await,
            vec![inserted_event_id]
        );
        assert_eq!(
            bitmap_ids(edge_label_neighbor_key(
                scope,
                EdgeDirection::Out,
                parent_id,
                &edge_label,
            ))
            .await,
            vec![inserted_event_id]
        );
        assert_eq!(
            bitmap_ids(global_edge_label_key(scope, &edge_label)).await,
            vec![inserted_edge_id]
        );
        assert_eq!(
            bitmap_ids(edge_pair_key(scope, parent_id, expired_event_id)).await,
            Vec::<u64>::new()
        );
        assert_eq!(
            bitmap_ids(edge_pair_key(scope, parent_id, inserted_event_id)).await,
            vec![inserted_edge_id]
        );
        let parent_adjacency = edges::decode_edges(
            &db.get(
                DataKey::Data {
                    scope,
                    kind: DataKeyKind::Adjacency(AdjacencyKey::new(parent_id)),
                }
                .to_bytes(),
            )
            .await
            .unwrap()
            .expect("parent adjacency remains"),
        )
        .unwrap();
        assert_eq!(
            parent_adjacency.iter_out().collect::<Vec<_>>(),
            vec![inserted_event_id]
        );
        let expired_adjacency = db
            .get(
                DataKey::Data {
                    scope,
                    kind: DataKeyKind::Adjacency(AdjacencyKey::new(expired_event_id)),
                }
                .to_bytes(),
            )
            .await
            .unwrap()
            .map(|value| edges::decode_edges(&value).unwrap())
            .unwrap_or_default();
        assert!(expired_adjacency.is_empty());
    }

    db.close().await.unwrap();
}

#[tokio::test]
async fn add_only_rows_merge_once_and_later_removals_observe_the_staged_overlay() {
    let transaction = transaction("add-remove-overlay").await;
    let scope = DataScope::LegacyUnscoped;
    let mut runtime = TopologyMutationRuntime::default();

    for node_id in [1, 2] {
        runtime.add_node_label(scope, "User", node_id).unwrap();
    }
    for edge_id in [10, 11] {
        runtime.add_edge_pair(scope, 1, 2, edge_id).unwrap();
    }
    runtime
        .add_adjacency(scope, 1, 2, helix_planner::ir::ExpandDirection::Out)
        .unwrap();
    runtime
        .add_adjacency(scope, 1, 3, helix_planner::ir::ExpandDirection::Out)
        .unwrap();
    runtime.add_edge_label(scope, 1, 2, "FOLLOWS", 10).unwrap();
    runtime.flush(&transaction).unwrap();

    runtime.remove_node_label(scope, "User", 1).unwrap();
    runtime.remove_edge_pair(scope, 1, 2, 10).unwrap();
    runtime
        .remove_adjacency(scope, 1, 2, helix_planner::ir::ExpandDirection::Out)
        .unwrap();
    runtime
        .remove_global_edge_label(scope, "FOLLOWS", 10)
        .unwrap();
    runtime.flush(&transaction).unwrap();

    let labels = secondary::SecondaryEqualityValue::decode(
        &transaction
            .get(node_label_key(scope, "User"))
            .await
            .unwrap()
            .expect("remaining node label row exists"),
    )
    .unwrap()
    .into_ids();
    assert_eq!(labels.iter().collect::<Vec<_>>(), vec![2]);
    let pairs = secondary::SecondaryEqualityValue::decode(
        &transaction
            .get(edge_pair_key(scope, 1, 2))
            .await
            .unwrap()
            .expect("remaining pair row exists"),
    )
    .unwrap()
    .into_ids();
    assert_eq!(pairs.iter().collect::<Vec<_>>(), vec![11]);
    let adjacency = edges::decode_edges(
        &transaction
            .get(
                DataKey::Data {
                    scope,
                    kind: DataKeyKind::Adjacency(AdjacencyKey::new(1)),
                }
                .to_bytes(),
            )
            .await
            .unwrap()
            .expect("remaining adjacency row exists"),
    )
    .unwrap();
    assert_eq!(adjacency.iter_out().collect::<Vec<_>>(), vec![3]);

    runtime.prepare(&transaction).unwrap();
    runtime.consume_prepared().unwrap();
}

#[tokio::test]
async fn coalesced_membership_deltas_keep_the_last_mutation_per_member() {
    let db = database("coalesced-last-membership-mutation").await;
    let transaction = db.begin(IsolationLevel::SerializableSnapshot).unwrap();
    let scope = DataScope::LegacyUnscoped;
    let mut runtime = TopologyMutationRuntime::default();

    runtime.add_node_label(scope, "User", 1).unwrap();
    runtime.remove_node_label(scope, "User", 1).unwrap();
    runtime.remove_node_label(scope, "User", 2).unwrap();
    runtime.add_node_label(scope, "User", 2).unwrap();
    runtime
        .add_adjacency(scope, 9, 1, helix_planner::ir::ExpandDirection::Both)
        .unwrap();
    runtime
        .remove_adjacency(scope, 9, 1, helix_planner::ir::ExpandDirection::Out)
        .unwrap();
    runtime
        .remove_adjacency(scope, 9, 2, helix_planner::ir::ExpandDirection::Both)
        .unwrap();
    runtime
        .add_adjacency(scope, 9, 2, helix_planner::ir::ExpandDirection::Out)
        .unwrap();
    runtime.prepare(&transaction).unwrap();
    runtime.consume_prepared().unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(
        secondary::SecondaryEqualityValue::decode(
            &db.get(node_label_key(scope, "User"))
                .await
                .unwrap()
                .expect("coalesced node-label row exists"),
        )
        .unwrap()
        .into_ids()
        .iter()
        .collect::<Vec<_>>(),
        vec![2]
    );
    let adjacency = edges::decode_edges(
        &db.get(
            DataKey::Data {
                scope,
                kind: DataKeyKind::Adjacency(AdjacencyKey::new(9)),
            }
            .to_bytes(),
        )
        .await
        .unwrap()
        .expect("coalesced adjacency row exists"),
    )
    .unwrap();
    assert_eq!(adjacency.iter_out().collect::<Vec<_>>(), vec![2]);
    assert_eq!(adjacency.iter_in().collect::<Vec<_>>(), vec![1]);

    db.close().await.unwrap();
}

#[tokio::test]
async fn prepared_runtime_rejects_further_collection() {
    let transaction = transaction("prepared-rejects-collection").await;
    let mut runtime = TopologyMutationRuntime::default();
    runtime.prepare(&transaction).unwrap();

    assert!(matches!(
        runtime.add_node_label(DataScope::LegacyUnscoped, "User", 1),
        Err(HelixDbError::InvariantViolation(_))
    ));
    assert!(matches!(
        runtime.flush(&transaction),
        Err(HelixDbError::InvariantViolation(_))
    ));
    // A rejected extra flush must retain the prepared state for commit.
    runtime.consume_prepared().unwrap();
}
