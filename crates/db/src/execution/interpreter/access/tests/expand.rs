use super::support::*;

#[tokio::test]
async fn edge_output_expansion_honors_direction_and_labels() {
    let db = test_support::open_db("access-edge-output-directions").await;
    let alice = test_support::add_user(&db, "alice").await;
    let bob = test_support::add_user(&db, "bob").await;
    let knows_id = test_support::add_edge(&db, alice, bob, "KNOWS").await;
    let follows_id = test_support::add_edge(&db, bob, alice, "FOLLOWS").await;
    let from_param = test_support::name("from");

    assert_eq!(
        run_edge_expand(
            &db,
            &from_param,
            PropertyValue::I64(alice as i64),
            ir::ExpandDirection::Out,
            ir::ExpandLabelPlan::Any,
        )
        .await,
        ExecutionValue::Scalars(vec![ExecutionScalar::EdgeId(knows_id)])
    );
    assert_eq!(
        run_edge_expand(
            &db,
            &from_param,
            PropertyValue::I64(alice as i64),
            ir::ExpandDirection::In,
            ir::ExpandLabelPlan::Any,
        )
        .await,
        ExecutionValue::Scalars(vec![ExecutionScalar::EdgeId(follows_id)])
    );
    assert_eq!(
        run_edge_expand(
            &db,
            &from_param,
            PropertyValue::I64(alice as i64),
            ir::ExpandDirection::Both,
            ir::ExpandLabelPlan::Any,
        )
        .await,
        ExecutionValue::Scalars(vec![
            ExecutionScalar::EdgeId(knows_id),
            ExecutionScalar::EdgeId(follows_id),
        ])
    );
    assert_eq!(
        run_edge_expand(
            &db,
            &from_param,
            PropertyValue::I64(alice as i64),
            ir::ExpandDirection::Out,
            ir::ExpandLabelPlan::Label(test_support::name("FOLLOWS")),
        )
        .await,
        ExecutionValue::Scalars(Vec::new())
    );
    assert_eq!(
        run_edge_expand(
            &db,
            &from_param,
            PropertyValue::I64(alice as i64),
            ir::ExpandDirection::In,
            ir::ExpandLabelPlan::Label(test_support::name("FOLLOWS")),
        )
        .await,
        ExecutionValue::Scalars(vec![ExecutionScalar::EdgeId(follows_id)])
    );
}

#[tokio::test]
async fn edge_output_expansion_preserves_input_multiplicity() {
    let db = test_support::open_db("access-edge-output-multiplicity").await;
    let alice = test_support::add_user(&db, "alice").await;
    let bob = test_support::add_user(&db, "bob").await;
    let knows_id = test_support::add_edge(&db, alice, bob, "KNOWS").await;
    let from_param = test_support::name("from");

    assert_eq!(
        run_edge_expand(
            &db,
            &from_param,
            PropertyValue::I64Array(vec![alice as i64, alice as i64]),
            ir::ExpandDirection::Out,
            ir::ExpandLabelPlan::Label(test_support::name("KNOWS")),
        )
        .await,
        ExecutionValue::Scalars(vec![
            ExecutionScalar::EdgeId(knows_id),
            ExecutionScalar::EdgeId(knows_id),
        ])
    );
}

#[tokio::test]
async fn edge_output_expansion_deduplicates_self_loop_for_both_direction() {
    let db = test_support::open_db("access-edge-output-self-loop").await;
    let alice = test_support::add_user(&db, "alice").await;
    let self_id = test_support::add_edge(&db, alice, alice, "SELF").await;
    let from_param = test_support::name("from");

    assert_eq!(
        run_edge_expand(
            &db,
            &from_param,
            PropertyValue::I64(alice as i64),
            ir::ExpandDirection::Both,
            ir::ExpandLabelPlan::Any,
        )
        .await,
        ExecutionValue::Scalars(vec![ExecutionScalar::EdgeId(self_id)])
    );
}

mod whole_value {
    use super::*;
    use crate::encoding::keys;
    use crate::error::HelixDbError;
    use crate::execution::interpreter::{ElementRef, ExecutionContext, ExecutionRow};
    use std::collections::BTreeSet;

    /// Forty parents with zero to four neighbours each, in scrambled order, a
    /// parent twice, one node with no adjacency at all, and edge rows: alone,
    /// arrived at from either endpoint, a self-loop and an absent edge.
    async fn fixture(name: &str) -> (HelixDB, Vec<ExecutionRow>) {
        let db = test_support::open_db(name).await;
        let mut parents = Vec::new();
        for index in 0..40 {
            parents.push(test_support::add_user(&db, &format!("parent-{index}")).await);
        }
        let mut edges = Vec::new();
        for (index, parent) in parents.iter().enumerate() {
            for fan in 0..index % 5 {
                let target = parents[(index + fan + 1) % parents.len()];
                let label = if fan % 2 == 0 { "KNOWS" } else { "FOLLOWS" };
                edges.push((
                    test_support::add_edge(&db, *parent, target, label).await,
                    *parent,
                    target,
                ));
            }
        }
        let self_loop = test_support::add_edge(&db, parents[3], parents[3], "KNOWS").await;
        let (edge, from, to) = edges[5];
        let arrived = |node| {
            let mut row = ExecutionRow::current(ElementRef::Node(node));
            row.set_current(ElementRef::Edge(edge));
            row
        };
        let rows = parents
            .iter()
            .rev()
            .step_by(3)
            .chain(parents.iter().step_by(3))
            .chain(parents.iter().skip(1).step_by(3))
            .copied()
            .chain([parents[7], u64::MAX])
            .map(|id| ExecutionRow::current(ElementRef::Node(id)))
            .chain([
                ExecutionRow::current(ElementRef::Edge(edge)),
                arrived(from),
                arrived(to),
                ExecutionRow::current(ElementRef::Edge(self_loop)),
                ExecutionRow::current(ElementRef::Edge(u64::MAX)),
                ExecutionRow::empty(),
            ])
            .collect();
        (db, rows)
    }

    /// One parent's expansion read the way expansion read before batches:
    /// its own label, adjacency, endpoint and pair rows, one at a time.
    async fn serial_ids(
        context: &ExecutionContext<'_>,
        row: &ExecutionRow,
        plan: &ir::ExpandPlan,
    ) -> Vec<u64> {
        let directions = |direction| match direction {
            ir::ExpandDirection::Out => vec![keys::indexes::EdgeDirection::Out],
            ir::ExpandDirection::In => vec![keys::indexes::EdgeDirection::In],
            ir::ExpandDirection::Both => vec![
                keys::indexes::EdgeDirection::Out,
                keys::indexes::EdgeDirection::In,
            ],
        };
        match (plan.output, row.current.clone()) {
            (ir::ExpandOutput::Nodes, Some(ElementRef::Node(node))) => {
                let mut ids = BTreeSet::new();
                match &plan.label {
                    ir::ExpandLabelPlan::Any => {
                        let key = context.storage_key(keys::DataKeyKind::Adjacency(
                            keys::AdjacencyKey::new(node),
                        ));
                        if let Some(value) = context.get_raw(&key).await.unwrap() {
                            let edges =
                                crate::query_resources::adjacency::Adjacency::decode(&value, None)
                                    .unwrap();
                            for direction in directions(plan.direction) {
                                match direction {
                                    keys::indexes::EdgeDirection::Out => {
                                        ids.extend(edges.iter_out())
                                    }
                                    keys::indexes::EdgeDirection::In => ids.extend(edges.iter_in()),
                                }
                            }
                        }
                    }
                    ir::ExpandLabelPlan::Label(label) => {
                        for direction in directions(plan.direction) {
                            ids.extend(
                                context
                                    .lookup_neighbors_by_label(direction, node, label.as_ref())
                                    .await
                                    .unwrap()
                                    .iter(),
                            );
                        }
                    }
                }
                ids.into_iter().collect()
            }
            (ir::ExpandOutput::Nodes, Some(ElementRef::Edge(edge))) => {
                let Some((from, to)) = context.get_edge_endpoints(edge).await.unwrap() else {
                    return Vec::new();
                };
                let previous = row
                    .path
                    .elements()
                    .iter()
                    .rev()
                    .find_map(|element| match element {
                        ElementRef::Node(id) => Some(*id),
                        ElementRef::Edge(_) => None,
                    });
                match (plan.direction, previous) {
                    (ir::ExpandDirection::Out, _) => vec![to],
                    (ir::ExpandDirection::In, _) => vec![from],
                    (ir::ExpandDirection::Both, Some(previous)) if previous == from => vec![to],
                    (ir::ExpandDirection::Both, Some(previous)) if previous == to => vec![from],
                    (ir::ExpandDirection::Both, _) if from == to => vec![from],
                    (ir::ExpandDirection::Both, _) => vec![from, to],
                }
            }
            (ir::ExpandOutput::Edges, Some(ElementRef::Node(node))) => {
                let filter = match &plan.label {
                    ir::ExpandLabelPlan::Any => None,
                    ir::ExpandLabelPlan::Label(label) => {
                        let ids = context
                            .lookup_global_edge_label_index(label.as_ref())
                            .await
                            .unwrap();
                        if ids.is_empty() {
                            return Vec::new();
                        }
                        Some(ids)
                    }
                };
                Box::pin(crate::execution::interpreter::access::EdgeCursor::new(
                    context,
                    node,
                    plan.direction,
                    &plan.label,
                    None,
                    7,
                ))
                .await
                .unwrap()
                .collect(context, filter.as_deref())
                .await
                .unwrap()
                .iter()
                .collect()
            }
            (_, _) => Vec::new(),
        }
    }

    /// Batched expansion produces exactly the rows a serial walk over the
    /// same parents does, for every direction, label and output, whether the
    /// parents' rows are read by one scan or by point gets.
    #[tokio::test]
    async fn expansion_matches_the_serial_walk() {
        let (db, rows) = fixture("access-expand-serial-oracle").await;
        // More parents than one expansion window holds.
        let rows = rows.iter().cycle().take(300).cloned().collect::<Vec<_>>();
        for direction in [
            ir::ExpandDirection::Out,
            ir::ExpandDirection::In,
            ir::ExpandDirection::Both,
        ] {
            for label in [
                ir::ExpandLabelPlan::Any,
                ir::ExpandLabelPlan::Label(test_support::name("KNOWS")),
                ir::ExpandLabelPlan::Label(test_support::name("MISSING")),
            ] {
                for output in [ir::ExpandOutput::Nodes, ir::ExpandOutput::Edges] {
                    let plan = ir::ExpandPlan {
                        direction,
                        label: label.clone(),
                        output,
                    };
                    let context = ExecutionContext::new(&db, context::ParamBindings::default());
                    let expanded = context
                        .expand(ExecutionValue::Stream(rows.clone()), &plan)
                        .await
                        .unwrap();
                    let mut serial = Vec::new();
                    for row in &rows {
                        for id in serial_ids(&context, row, &plan).await {
                            let mut next = row.clone();
                            next.set_current(match output {
                                ir::ExpandOutput::Nodes => ElementRef::Node(id),
                                ir::ExpandOutput::Edges => ElementRef::Edge(id),
                            });
                            serial.push(next);
                        }
                    }
                    assert!(
                        !serial.is_empty()
                            || label == ir::ExpandLabelPlan::Label(test_support::name("MISSING")),
                        "{plan:?}"
                    );
                    assert_eq!(expanded, ExecutionValue::Stream(serial), "{plan:?}");
                    // Each parent alone, read with point gets, expands the same.
                    let label = match output {
                        ir::ExpandOutput::Nodes => None,
                        ir::ExpandOutput::Edges => {
                            context.edge_output_label(&plan.label).await.unwrap()
                        }
                    };
                    for row in rows.iter().take(60) {
                        let alone = context
                            .expansion_batch(std::slice::from_ref(row), &plan, label.as_ref())
                            .await
                            .unwrap()
                            .pop()
                            .unwrap()
                            .unwrap();
                        assert_eq!(alone, serial_ids(&context, row, &plan).await, "{plan:?}");
                    }
                }
            }
        }
    }

    /// A batch reads each keyspace it needs once: nearby parents with one
    /// scan, scattered ones with a point get per merge-backed row and one
    /// multi-get of endpoint rows.
    #[tokio::test]
    async fn batches_read_near_rows_by_scan_and_scattered_rows_by_point() {
        let db = test_support::open_db("access-expand-read-shape").await;
        let gap = usize::try_from(super::super::super::expand::DENSE_ID_GAP).unwrap();
        let mut nodes = Vec::new();
        for index in 0..4 * (gap + 1) {
            nodes.push(test_support::add_user(&db, &format!("node-{index}")).await);
        }
        let mut edges = Vec::new();
        for (index, node) in nodes.iter().enumerate() {
            let target = nodes[(index + 1) % nodes.len()];
            edges.push(test_support::add_edge(&db, *node, target, "KNOWS").await);
        }
        // Their neighbors and pairs lie near them too.
        let near = nodes[1..5].to_vec();
        let far = nodes.iter().step_by(gap + 1).copied().collect::<Vec<_>>();
        let near_edges = edges[..4].to_vec();
        let far_edges = edges.iter().step_by(gap + 1).copied().collect::<Vec<_>>();
        let plan = |label, output| ir::ExpandPlan {
            direction: ir::ExpandDirection::Both,
            label,
            output,
        };
        let knows = || ir::ExpandLabelPlan::Label(test_support::name("KNOWS"));
        for (parents, element, plan, expected) in [
            // Out and in label rows, one scan each.
            (
                &near,
                ElementRef::Node as fn(u64) -> ElementRef,
                plan(knows(), ir::ExpandOutput::Nodes),
                (2, 0, 0),
            ),
            (
                &far,
                ElementRef::Node,
                plan(knows(), ir::ExpandOutput::Nodes),
                (0, 8, 0),
            ),
            // One adjacency scan.
            (
                &near,
                ElementRef::Node,
                plan(ir::ExpandLabelPlan::Any, ir::ExpandOutput::Nodes),
                (1, 0, 0),
            ),
            (
                &far,
                ElementRef::Node,
                plan(ir::ExpandLabelPlan::Any, ir::ExpandOutput::Nodes),
                (0, 4, 0),
            ),
            // Label rows, then their pairs in one scan: each far parent's two
            // pairs lie together.
            (
                &near,
                ElementRef::Node,
                plan(knows(), ir::ExpandOutput::Edges),
                (3, 0, 0),
            ),
            (
                &far,
                ElementRef::Node,
                plan(knows(), ir::ExpandOutput::Edges),
                (1, 8, 0),
            ),
            // Endpoint rows: one scan, or one multi-get.
            (
                &near_edges,
                ElementRef::Edge,
                plan(knows(), ir::ExpandOutput::Nodes),
                (1, 0, 0),
            ),
            (
                &far_edges,
                ElementRef::Edge,
                plan(knows(), ir::ExpandOutput::Nodes),
                (0, 0, 1),
            ),
        ] {
            let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
            let budget = crate::query_resources::Budget::new(1024 * 1024);
            context.row_memory = Some(budget.clone());
            context.enable_request_read_view().await.unwrap();
            let label = match plan.output {
                ir::ExpandOutput::Nodes => None,
                ir::ExpandOutput::Edges => context.edge_output_label(&plan.label).await.unwrap(),
            };
            let before = budget.reads();
            let rows = parents
                .iter()
                .map(|id| ExecutionRow::current(element(*id)))
                .collect::<Vec<_>>();
            let expanded = context
                .expansion_batch(&rows, &plan, label.as_ref())
                .await
                .unwrap();
            assert!(expanded.iter().all(|ids| !ids.as_ref().unwrap().is_empty()));
            let after = budget.reads();
            assert_eq!(
                (
                    after.scans - before.scans,
                    after.point_gets - before.point_gets,
                    after.multi_get_batches - before.multi_get_batches,
                ),
                expected,
                "{parents:?} {plan:?}"
            );
            drop((expanded, label));
            context.close_request_read_view().unwrap();
            assert_eq!(budget.available(), 1024 * 1024);
        }
        db.close().await.unwrap();
    }

    /// A parent whose stored rows do not decode fails alone: the batch's
    /// other parents still expand, before and after it.
    #[tokio::test]
    async fn a_corrupt_parent_fails_only_its_own_expansion() {
        let db = test_support::open_db("access-expand-corrupt-parent").await;
        let nodes = [
            test_support::add_user(&db, "a").await,
            test_support::add_user(&db, "b").await,
            test_support::add_user(&db, "c").await,
        ];
        test_support::add_edge(&db, nodes[0], nodes[1], "KNOWS").await;
        test_support::add_edge(&db, nodes[2], nodes[0], "KNOWS").await;
        let context = ExecutionContext::new(&db, context::ParamBindings::default());
        for kind in [
            keys::DataKeyKind::Adjacency(keys::AdjacencyKey::new(nodes[1])),
            keys::DataKeyKind::PropertyIndex(keys::indexes::PropertyIndexKey::EdgeLabelNeighbor(
                keys::indexes::label::EdgeLabelNeighborKey::new(
                    keys::indexes::EdgeDirection::Out,
                    nodes[1],
                    keys::indexes::label::LabelIdentity::new("KNOWS").unwrap(),
                ),
            )),
        ] {
            db.inner_db()
                .put(
                    context.storage_key(kind),
                    bytes::Bytes::from_static(b"corrupt"),
                )
                .await
                .unwrap();
        }
        let rows = nodes
            .iter()
            .map(|id| ExecutionRow::current(ElementRef::Node(*id)))
            .collect::<Vec<_>>();
        for (label, output) in [
            (ir::ExpandLabelPlan::Any, ir::ExpandOutput::Nodes),
            (ir::ExpandLabelPlan::Any, ir::ExpandOutput::Edges),
            (
                ir::ExpandLabelPlan::Label(test_support::name("KNOWS")),
                ir::ExpandOutput::Nodes,
            ),
            (
                ir::ExpandLabelPlan::Label(test_support::name("KNOWS")),
                ir::ExpandOutput::Edges,
            ),
        ] {
            let plan = ir::ExpandPlan {
                direction: ir::ExpandDirection::Out,
                label,
                output,
            };
            let edge_label = match output {
                ir::ExpandOutput::Nodes => None,
                ir::ExpandOutput::Edges => context.edge_output_label(&plan.label).await.unwrap(),
            };
            let expanded = context
                .expansion_batch(&rows, &plan, edge_label.as_ref())
                .await
                .unwrap();
            assert_eq!(expanded[0].as_ref().unwrap().len(), 1, "{plan:?}");
            assert!(
                matches!(expanded[1], Err(HelixDbError::Encoding(_))),
                "{plan:?}"
            );
            assert_eq!(expanded[2].as_ref().unwrap().len(), 1, "{plan:?}");
            assert!(matches!(
                context
                    .expand(ExecutionValue::Stream(rows.clone()), &plan)
                    .await,
                Err(HelixDbError::Encoding(_))
            ));
        }
        db.close().await.unwrap();
    }

    /// The deadline stops an expansion whether it expires before a parent is
    /// read or while its neighbours become rows.
    #[tokio::test]
    async fn expansion_respects_the_deadline() {
        let (db, rows) = fixture("access-expand-deadline").await;
        for successful_checks in [0, 1, 5, 20] {
            let context = ExecutionContext::new(&db, context::ParamBindings::default());
            context.fail_deadline_after(successful_checks);
            assert!(
                matches!(
                    context
                        .expand(
                            ExecutionValue::Stream(rows.clone()),
                            &ir::ExpandPlan {
                                direction: ir::ExpandDirection::Both,
                                label: ir::ExpandLabelPlan::Any,
                                output: ir::ExpandOutput::Nodes,
                            },
                        )
                        .await,
                    Err(HelixDbError::QueryDeadlineExceeded)
                ),
                "{successful_checks}"
            );
        }
    }
}
