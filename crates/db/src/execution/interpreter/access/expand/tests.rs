use helix_planner::context;

use super::super::super::test_support;
use super::*;

#[tokio::test]
async fn pair_batches_are_bounded_deduplicate_members_and_release_failed_admission() {
    let db = test_support::open_db("expand-pair-batches").await;
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    ctx.row_memory = Some(crate::query_resources::Budget::new(2 * 1024 * 1024));
    for target in 0..1025 {
        let ids = [target % 11, 100 + target % 11].into_iter().collect();
        let mut bytes = values::indexes::equality::SecondaryEqualityBitmapValue::new(ids)
            .encode()
            .to_vec();
        // Built-in pair rows retain the portable-prefix compatibility rule.
        bytes.push(255);
        db.inner_db()
            .put(
                ctx.storage_key(keys::DataKeyKind::EdgePairIndex(
                    keys::EdgePairIndexKey::new(7, target),
                )),
                bytes::Bytes::from(bytes),
            )
            .await
            .unwrap();
    }
    ctx.enable_request_read_view().await.unwrap();
    let filter = (0..11).collect::<roaring::RoaringTreemap>();
    for batch_size in [512, 17] {
        let cursor = super::super::EdgeCursor::from_pairs(
            (0..1026).map(|target| (7, target)).collect(),
            batch_size,
        );
        let output = Box::pin(cursor.collect(&ctx, Some(&filter))).await.unwrap();
        assert_eq!(
            output.iter().collect::<Vec<_>>(),
            (0..11).collect::<Vec<_>>()
        );
        drop(output);
        assert_eq!(
            ctx.row_memory.as_ref().unwrap().available(),
            2 * 1024 * 1024
        );
    }
    let budget = ctx.row_memory.as_ref().unwrap();
    // Merge-backed pair keys are read with point gets, never multi-gets.
    assert_eq!(budget.reads().point_gets, 2 * 1026);
    assert_eq!(budget.reads().multi_get_batches, 0);
    let empty = super::super::EdgeCursor::empty(512)
        .collect(&ctx, None)
        .await
        .unwrap();
    assert!(empty.is_empty());
    drop(empty);
    assert_eq!(budget.reads().point_gets, 2 * 1026);
    let cursor =
        super::super::EdgeCursor::from_pairs((0..1026).map(|target| (7, target)).collect(), 16);
    let (batch, rest) = Box::pin(cursor.next_batch(&ctx)).await.unwrap().unwrap();
    assert_eq!(batch.ids().len(), 16);
    assert_eq!(budget.reads().point_gets, 2 * 1026 + 16);
    assert!(budget.available() < 2 * 1024 * 1024);
    drop(batch);
    drop(rest);
    assert_eq!(budget.available(), 2 * 1024 * 1024);
    ctx.row_memory = Some(crate::query_resources::Budget::new(32 * 1024));
    let cursor =
        super::super::EdgeCursor::from_pairs((0..512).map(|target| (7, target)).collect(), 512);
    assert!(matches!(
        Box::pin(cursor.next_batch(&ctx)).await,
        Err(HelixDbError::QueryMemoryLimitExceeded)
    ));
    assert_eq!(ctx.row_memory.as_ref().unwrap().reads().point_gets, 0);
    assert_eq!(ctx.row_memory.as_ref().unwrap().available(), 32 * 1024);
    ctx.close_request_read_view().unwrap();
    db.close().await.unwrap();
}

/// Labeled edge expansion decodes the source's label-neighbor row for the
/// selected direction. A corrupt row fails the expansion in that direction
/// instead of reading as an empty neighborhood.
#[tokio::test]
async fn corrupt_label_neighbor_rows_fail_labeled_edge_expansion() {
    use crate::encoding::indexes;
    let db = test_support::open_db("expand-corrupt-label-neighbors").await;
    let alice = test_support::add_user(&db, "alice").await;
    let bob = test_support::add_user(&db, "bob").await;
    test_support::add_edge(&db, alice, bob, "KNOWS").await;
    let label = test_support::name("KNOWS");
    for (index_direction, node) in [
        (indexes::EdgeDirection::Out, alice),
        (indexes::EdgeDirection::In, bob),
    ] {
        db.inner_db()
            .put(
                keys::DataKey::Data {
                    scope: keys::scope::DataScope::LegacyUnscoped,
                    kind: keys::DataKeyKind::PropertyIndex(
                        indexes::PropertyIndexKey::EdgeLabelNeighbor(
                            indexes::label::EdgeLabelNeighborKey::new(
                                index_direction,
                                node,
                                indexes::label::LabelIdentity::new(label.as_ref()).unwrap(),
                            ),
                        ),
                    ),
                }
                .to_bytes(),
                bytes::Bytes::from_static(b"corrupt label-neighbor bitmap"),
            )
            .await
            .unwrap();
    }
    let ctx = ExecutionContext::new(&db, context::ParamBindings::default());

    for (direction, node) in [
        (ir::ExpandDirection::Out, alice),
        (ir::ExpandDirection::In, bob),
    ] {
        assert!(matches!(
            ctx.expand(
                ExecutionValue::Stream(vec![ExecutionRow::current(ElementRef::Node(node))]),
                &ir::ExpandPlan {
                    direction,
                    label: ir::ExpandLabelPlan::Label(label.clone()),
                    output: ir::ExpandOutput::Edges,
                },
            )
            .await,
            Err(HelixDbError::Encoding(_))
        ));
        assert!(matches!(
            ctx.expand_edge_candidate_ids(
                node,
                direction,
                &ir::ExpandLabelPlan::Label(label.clone()),
                None,
                512,
            )
            .await,
            Err(HelixDbError::Encoding(_))
        ));
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn bound_endpoint_expansion_probes_exact_pairs_in_every_direction() {
    let db = test_support::open_db("expand-bound-endpoints").await;
    let a = test_support::add_user(&db, "a").await;
    let b = test_support::add_user(&db, "b").await;
    let forward = test_support::add_edge(&db, a, b, "R").await;
    let parallel = test_support::add_edge(&db, a, b, "S").await;
    let backward = test_support::add_edge(&db, b, a, "R").await;
    let self_loop = test_support::add_edge(&db, a, a, "R").await;
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    ctx.row_memory = Some(crate::query_resources::Budget::new(1024 * 1024));
    // Unreadable adjacency proves this path does not scan the neighborhood.
    db.inner_db()
        .put(
            ctx.storage_key(keys::DataKeyKind::Adjacency(keys::AdjacencyKey::new(a))),
            bytes::Bytes::from_static(b"must not decode adjacency"),
        )
        .await
        .unwrap();
    ctx.enable_request_read_view().await.unwrap();
    for (direction, target, expected, reads) in [
        (ir::ExpandDirection::Out, b, vec![forward, parallel], 1),
        (ir::ExpandDirection::In, b, vec![backward], 1),
        (
            ir::ExpandDirection::Both,
            b,
            vec![forward, parallel, backward],
            2,
        ),
        (ir::ExpandDirection::Both, a, vec![self_loop], 1),
        (ir::ExpandDirection::Out, u64::MAX, vec![], 1),
    ] {
        let before = ctx.row_memory.as_ref().unwrap().reads();
        let ids = ctx
            .expand_edge_candidate_ids(a, direction, &ir::ExpandLabelPlan::Any, Some(target), 512)
            .await
            .unwrap();
        assert_eq!(ids.into_iter().collect::<Vec<_>>(), expected);
        let after = ctx.row_memory.as_ref().unwrap().reads();
        assert_eq!(after.point_gets - before.point_gets, reads);
        assert_eq!(after.multi_get_batches, before.multi_get_batches);
        assert_eq!(ctx.row_memory.as_ref().unwrap().available(), 1024 * 1024);
    }
    ctx.close_request_read_view().unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn any_node_expansion_covers_all_directions_and_missing_adjacency() {
    let db = test_support::open_db("expand-any-node-directions").await;
    let alice = test_support::add_user(&db, "alice").await;
    let bob = test_support::add_user(&db, "bob").await;
    let carol = test_support::add_user(&db, "carol").await;
    test_support::add_edge(&db, alice, bob, "KNOWS").await;
    test_support::add_edge(&db, carol, alice, "FOLLOWS").await;
    let context = ExecutionContext::new(&db, context::ParamBindings::default());
    let node_ids = |value: ExecutionValue| {
        let ExecutionValue::Stream(rows) = value else {
            panic!("expansion should return a stream");
        };
        rows.into_iter()
            .map(|row| match row.current {
                Some(ElementRef::Node(id)) => id,
                other => panic!("expected expanded node row, got {other:?}"),
            })
            .collect::<Vec<_>>()
    };

    for (direction, expected) in [
        (ir::ExpandDirection::Out, vec![bob]),
        (ir::ExpandDirection::In, vec![carol]),
        (ir::ExpandDirection::Both, vec![bob, carol]),
    ] {
        let value = context
            .expand(
                ExecutionValue::Stream(vec![ExecutionRow::current(ElementRef::Node(alice))]),
                &ir::ExpandPlan {
                    direction,
                    label: ir::ExpandLabelPlan::Any,
                    output: ir::ExpandOutput::Nodes,
                },
            )
            .await
            .expect("any-node expansion succeeds");
        assert_eq!(node_ids(value), expected);
    }

    let missing = context
        .expand(
            ExecutionValue::Stream(vec![ExecutionRow::current(ElementRef::Node(u64::MAX))]),
            &ir::ExpandPlan {
                direction: ir::ExpandDirection::Out,
                label: ir::ExpandLabelPlan::Any,
                output: ir::ExpandOutput::Nodes,
            },
        )
        .await
        .expect("missing adjacency is empty");
    assert_eq!(missing, ExecutionValue::Stream(Vec::new()));
}

#[tokio::test]
async fn edge_current_node_expansion_uses_direction_path_and_self_loop_contracts() {
    let db = test_support::open_db("expand-edge-current-directions").await;
    let alice = test_support::add_user(&db, "alice").await;
    let bob = test_support::add_user(&db, "bob").await;
    let edge = test_support::add_edge(&db, alice, bob, "KNOWS").await;
    let self_edge = test_support::add_edge(&db, alice, alice, "SELF").await;
    let context = ExecutionContext::new(&db, context::ParamBindings::default());
    let node_ids = |value: ExecutionValue| {
        let ExecutionValue::Stream(rows) = value else {
            panic!("expansion should return a stream");
        };
        rows.into_iter()
            .map(|row| match row.current {
                Some(ElementRef::Node(id)) => id,
                other => panic!("expected expanded node row, got {other:?}"),
            })
            .collect::<Vec<_>>()
    };
    let mut from_path = ExecutionRow::current(ElementRef::Node(alice));
    from_path.set_current(ElementRef::Edge(edge));
    let mut to_path = ExecutionRow::current(ElementRef::Node(bob));
    to_path.set_current(ElementRef::Edge(edge));

    let both = context
        .expand(
            ExecutionValue::Stream(vec![
                ExecutionRow::current(ElementRef::Edge(edge)),
                from_path,
                to_path,
                ExecutionRow::current(ElementRef::Edge(self_edge)),
                ExecutionRow::current(ElementRef::Edge(u64::MAX)),
                ExecutionRow::empty(),
            ]),
            &ir::ExpandPlan {
                direction: ir::ExpandDirection::Both,
                label: ir::ExpandLabelPlan::Any,
                output: ir::ExpandOutput::Nodes,
            },
        )
        .await
        .expect("edge-current both expansion succeeds");
    assert_eq!(node_ids(both), vec![alice, bob, bob, alice, alice]);

    for (direction, expected) in [
        (ir::ExpandDirection::Out, vec![bob]),
        (ir::ExpandDirection::In, vec![alice]),
    ] {
        let value = context
            .expand(
                ExecutionValue::Stream(vec![ExecutionRow::current(ElementRef::Edge(edge))]),
                &ir::ExpandPlan {
                    direction,
                    label: ir::ExpandLabelPlan::Any,
                    output: ir::ExpandOutput::Nodes,
                },
            )
            .await
            .expect("edge-current directed expansion succeeds");
        assert_eq!(node_ids(value), expected);
    }
}

#[tokio::test]
async fn edge_output_expansion_skips_absent_labels_non_nodes_and_missing_adjacency() {
    let db = test_support::open_db("expand-edge-output-empty-inputs").await;
    let alice = test_support::add_user(&db, "alice").await;
    let bob = test_support::add_user(&db, "bob").await;
    let edge = test_support::add_edge(&db, alice, bob, "KNOWS").await;
    let context = ExecutionContext::new(&db, context::ParamBindings::default());

    let absent_label = context
        .expand(
            ExecutionValue::Stream(vec![ExecutionRow::current(ElementRef::Node(alice))]),
            &ir::ExpandPlan {
                direction: ir::ExpandDirection::Out,
                label: ir::ExpandLabelPlan::Label(test_support::name("MISSING")),
                output: ir::ExpandOutput::Edges,
            },
        )
        .await
        .expect("absent edge label is empty");
    assert_eq!(absent_label, ExecutionValue::Stream(Vec::new()));

    let non_nodes = context
        .expand(
            ExecutionValue::Stream(vec![
                ExecutionRow::current(ElementRef::Edge(edge)),
                ExecutionRow::empty(),
                ExecutionRow::current(ElementRef::Node(u64::MAX)),
            ]),
            &ir::ExpandPlan {
                direction: ir::ExpandDirection::Both,
                label: ir::ExpandLabelPlan::Any,
                output: ir::ExpandOutput::Edges,
            },
        )
        .await
        .expect("non-node and missing adjacency inputs are skipped");
    assert_eq!(non_nodes, ExecutionValue::Stream(Vec::new()));
}
