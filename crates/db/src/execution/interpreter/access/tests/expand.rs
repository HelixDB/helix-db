use super::super::expand::{Bound, Scans};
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
        let rows = fixture_rows(&db).await;
        (db, rows)
    }

    /// The parents of [`fixture`], written to `db`.
    async fn fixture_rows(db: &HelixDB) -> Vec<ExecutionRow> {
        let mut parents = Vec::new();
        for index in 0..40 {
            parents.push(test_support::add_user(db, &format!("parent-{index}")).await);
        }
        let mut edges = Vec::new();
        for (index, parent) in parents.iter().enumerate() {
            for fan in 0..index % 5 {
                let target = parents[(index + fan + 1) % parents.len()];
                let label = if fan % 2 == 0 { "KNOWS" } else { "FOLLOWS" };
                edges.push((
                    test_support::add_edge(db, *parent, target, label).await,
                    *parent,
                    target,
                ));
            }
        }
        let self_loop = test_support::add_edge(db, parents[3], parents[3], "KNOWS").await;
        let (edge, from, to) = edges[5];
        let arrived = |node| {
            let mut row = ExecutionRow::current(ElementRef::Node(node));
            row.set_current(ElementRef::Edge(edge));
            row
        };
        parents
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
            .collect()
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
                            .expansion_batch(
                                std::slice::from_ref(row),
                                &plan,
                                label.as_ref(),
                                None,
                                &Scans::default(),
                            )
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
                .expansion_batch(&rows, &plan, label.as_ref(), None, &Scans::default())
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
                .expansion_batch(&rows, &plan, edge_label.as_ref(), None, &Scans::default())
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

    /// A pair row that does not decode fails its node's edge expansion
    /// alone, as a corrupt adjacency or label row does.
    #[tokio::test]
    async fn a_corrupt_pair_row_fails_only_its_own_edge_expansion() {
        let db = test_support::open_db("access-expand-corrupt-pair").await;
        let nodes = [
            test_support::add_user(&db, "a").await,
            test_support::add_user(&db, "b").await,
            test_support::add_user(&db, "c").await,
        ];
        for (from, to) in [(0, 1), (1, 2), (2, 0)] {
            test_support::add_edge(&db, nodes[from], nodes[to], "KNOWS").await;
        }
        let context = ExecutionContext::new(&db, context::ParamBindings::default());
        db.inner_db()
            .put(
                context.storage_key(keys::DataKeyKind::EdgePairIndex(
                    keys::EdgePairIndexKey::new(nodes[1], nodes[2]),
                )),
                bytes::Bytes::from_static(b"corrupt"),
            )
            .await
            .unwrap();
        let rows = nodes
            .iter()
            .map(|id| ExecutionRow::current(ElementRef::Node(*id)))
            .collect::<Vec<_>>();
        for label in [
            ir::ExpandLabelPlan::Any,
            ir::ExpandLabelPlan::Label(test_support::name("KNOWS")),
        ] {
            let plan = ir::ExpandPlan {
                direction: ir::ExpandDirection::Out,
                label,
                output: ir::ExpandOutput::Edges,
            };
            let edge_label = context.edge_output_label(&plan.label).await.unwrap();
            let expanded = context
                .expansion_batch(&rows, &plan, edge_label.as_ref(), None, &Scans::default())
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

    /// Rows of scattered parents are read concurrently, up to the request's
    /// index-read bound.
    #[tokio::test]
    async fn scattered_rows_are_read_concurrently_up_to_the_bound() {
        use std::sync::atomic::Ordering;

        let db = test_support::open_db("access-expand-concurrency").await;
        let bound = crate::execution::interpreter::access::PARALLEL_INDEX_READS.get();
        let gap = super::super::super::expand::DENSE_ID_GAP;
        // Absent parents far apart: each is one point get.
        let rows = (0..4 * u64::try_from(bound).unwrap())
            .map(|index| ExecutionRow::current(ElementRef::Node(1 + index * 10 * gap)))
            .collect::<Vec<_>>();
        let peak = &db.inner.peak_index_child_reads;
        peak.store(0, Ordering::SeqCst);
        let context = ExecutionContext::new(&db, context::ParamBindings::default());
        let expanded = context
            .expand(
                ExecutionValue::Stream(rows),
                &ir::ExpandPlan {
                    direction: ir::ExpandDirection::Out,
                    label: ir::ExpandLabelPlan::Any,
                    output: ir::ExpandOutput::Nodes,
                },
            )
            .await
            .unwrap();
        assert_eq!(expanded, ExecutionValue::Stream(Vec::new()));
        assert_eq!(peak.load(Ordering::SeqCst), bound);
        db.close().await.unwrap();
    }

    /// One node's pairs to nearby targets are read by one scan. Its pairs to
    /// scattered targets, between which lie its pairs of another label, are
    /// scanned only until stepping over those costs more than point gets:
    /// the rest are point gets.
    #[tokio::test]
    async fn one_nodes_pairs_are_read_as_their_targets_lie() {
        let db = test_support::open_db("access-expand-one-node-pairs").await;
        let gap = usize::try_from(super::super::super::expand::DENSE_ID_GAP).unwrap();
        let hub = test_support::add_user(&db, "hub").await;
        let mut targets = Vec::new();
        for index in 0..4 * (4 * gap) {
            targets.push(test_support::add_user(&db, &format!("target-{index}")).await);
        }
        for (index, target) in targets.iter().enumerate() {
            test_support::add_edge(&db, hub, *target, "KNOWS").await;
            if index % (4 * gap) == 0 {
                test_support::add_edge(&db, hub, *target, "LIKES").await;
            }
        }
        // One label row point get, then the pairs: one scan, or one scan that
        // seeks to the second pair and stops, then a point get for each other.
        for (label, pairs, expected) in [("KNOWS", targets.len(), (1, 1)), ("LIKES", 4, (1, 3))] {
            let plan = ir::ExpandPlan {
                direction: ir::ExpandDirection::Out,
                label: ir::ExpandLabelPlan::Label(test_support::name(label)),
                output: ir::ExpandOutput::Edges,
            };
            let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
            let budget = crate::query_resources::Budget::new(1024 * 1024);
            context.row_memory = Some(budget.clone());
            context.enable_request_read_view().await.unwrap();
            let edge_label = context.edge_output_label(&plan.label).await.unwrap();
            let before = budget.reads();
            let expanded = context
                .expansion_batch(
                    &[ExecutionRow::current(ElementRef::Node(hub))],
                    &plan,
                    edge_label.as_ref(),
                    None,
                    &Scans::default(),
                )
                .await
                .unwrap();
            assert_eq!(expanded[0].as_ref().unwrap().len(), pairs, "{label}");
            let after = budget.reads();
            assert_eq!(
                (
                    after.scans - before.scans,
                    after.point_gets - before.point_gets
                ),
                expected,
                "{label}"
            );
            drop((expanded, edge_label));
            context.close_request_read_view().unwrap();
        }
        db.close().await.unwrap();
    }

    /// Light parents between nodes of many rows: a batch's scan steps over
    /// the rows between them, costs more than point gets would, and turns
    /// scans of that keyspace off for the later batches of its expansion,
    /// which read by point gets and expand the same. Another keyspace, and a
    /// new expansion, scan again.
    #[tokio::test]
    async fn a_scan_over_its_allowance_turns_scans_off_for_later_batches() {
        let db = test_support::open_db("access-expand-scans-over").await;
        let target = test_support::add_user(&db, "target").await;
        let mut light = Vec::new();
        let mut heavy = Vec::new();
        for index in 0..8 {
            light.push(test_support::add_user(&db, &format!("light-{index}")).await);
            heavy.push(test_support::add_user(&db, &format!("heavy-{index}")).await);
        }
        for (light, heavy) in light.iter().zip(&heavy) {
            test_support::add_edge(&db, *light, target, "KNOWS").await;
            for label in 0..24 {
                test_support::add_edge(&db, *heavy, target, &format!("LABEL_{label}")).await;
            }
        }
        let rows = light
            .iter()
            .map(|id| ExecutionRow::current(ElementRef::Node(*id)))
            .collect::<Vec<_>>();
        let plan = |direction| ir::ExpandPlan {
            direction,
            label: ir::ExpandLabelPlan::Label(test_support::name("KNOWS")),
            output: ir::ExpandOutput::Nodes,
        };
        let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
        let budget = crate::query_resources::Budget::new(1024 * 1024);
        context.row_memory = Some(budget.clone());
        context.enable_request_read_view().await.unwrap();
        let scans = Scans::default();
        // The (scans, point gets) of a batch of four parents, each expanding
        // to `ids`.
        let batch = async |rows: &[ExecutionRow], direction, scans: &Scans, ids: &[u64]| {
            let before = budget.reads();
            let expanded = context
                .expansion_batch(rows, &plan(direction), None, None, scans)
                .await
                .unwrap();
            assert!(expanded
                .into_iter()
                .all(|expanded| expanded.unwrap() == ids));
            let after = budget.reads();
            (
                after.scans - before.scans,
                after.point_gets - before.point_gets,
            )
        };
        let (out, into) = (ir::ExpandDirection::Out, ir::ExpandDirection::In);
        // The first batch scans, steps over a heavy node's rows to the second
        // parent and stops: the other two are point gets.
        assert_eq!(batch(&rows[..4], out, &scans, &[target]).await, (1, 2));
        assert_eq!(batch(&rows[4..], out, &scans, &[target]).await, (0, 4));
        assert_eq!(
            batch(&rows[4..], out, &Scans::default(), &[target]).await,
            (1, 2)
        );
        // No rows lie between the parents' incoming rows: one scan reads them.
        assert_eq!(batch(&rows[4..], into, &scans, &[]).await, (1, 0));
        context.close_request_read_view().unwrap();
        db.close().await.unwrap();
    }

    /// Inside a write transaction an expansion reads only its parents' rows
    /// (and, for edge output, their pair rows), even nearby ones: another
    /// request's commit to a node between them leaves the transaction free to
    /// commit, and one to a parent does not.
    #[tokio::test]
    async fn expansion_in_a_write_transaction_conflicts_only_on_rows_it_read() {
        use crate::transaction::Mutation as _;

        let db = test_support::open_db("access-expand-write-conflicts").await;
        let mut nodes = Vec::new();
        for index in 0..10 {
            nodes.push(test_support::add_user(&db, &format!("node-{index}")).await);
        }
        for pair in nodes.windows(2) {
            test_support::add_edge(&db, pair[0], pair[1], "KNOWS").await;
        }
        let rows = nodes
            .iter()
            .step_by(2)
            .map(|id| ExecutionRow::current(ElementRef::Node(*id)))
            .collect::<Vec<_>>();
        let knows = || ir::ExpandLabelPlan::Label(test_support::name("KNOWS"));
        for (label, output, from, conflicts) in [
            (
                ir::ExpandLabelPlan::Any,
                ir::ExpandOutput::Nodes,
                nodes[5],
                false,
            ),
            (knows(), ir::ExpandOutput::Nodes, nodes[5], false),
            (
                ir::ExpandLabelPlan::Any,
                ir::ExpandOutput::Edges,
                nodes[5],
                false,
            ),
            (knows(), ir::ExpandOutput::Edges, nodes[5], false),
            (
                ir::ExpandLabelPlan::Any,
                ir::ExpandOutput::Nodes,
                nodes[4],
                true,
            ),
            (
                ir::ExpandLabelPlan::Any,
                ir::ExpandOutput::Edges,
                nodes[4],
                true,
            ),
        ] {
            let plan = ir::ExpandPlan {
                direction: ir::ExpandDirection::Out,
                label,
                output,
            };
            let expected = ExecutionContext::new(&db, context::ParamBindings::default())
                .expand(ExecutionValue::Stream(rows.clone()), &plan)
                .await
                .unwrap();
            let ExecutionValue::Stream(expected_rows) = &expected else {
                panic!("expansion returns a stream");
            };
            // Every parent has a KNOWS edge; earlier cases add LIKES edges.
            assert!(expected_rows.len() >= rows.len(), "{plan:?}");
            let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
            context.enable_request_write_scope().await.unwrap();
            let expanded = context
                .expand(ExecutionValue::Stream(rows.clone()), &plan)
                .await
                .unwrap();
            assert_eq!(expanded, expected, "{plan:?}");
            test_support::add_edge(&db, from, nodes[9], "LIKES").await;
            context
                .active_write_tx()
                .unwrap()
                .txn
                .put(b"access-expand-write-conflicts", b"staged")
                .unwrap();
            let committed = context.commit_request_write_scope().await;
            assert_eq!(committed.is_err(), conflicts, "{plan:?} {committed:?}");
        }
        db.close().await.unwrap();
    }

    /// A bounded batch decodes the neighbor rows of its parents in order, up
    /// to the first parent past the bound: the rows of the parents after it,
    /// read with the batch, are never decoded.
    #[tokio::test]
    async fn parents_past_the_bound_are_not_decoded() {
        let db = test_support::open_db("access-expand-bounded-decodes").await;
        let mut nodes = Vec::new();
        for index in 0..6 {
            nodes.push(test_support::add_user(&db, &format!("node-{index}")).await);
        }
        for (index, node) in nodes.iter().enumerate() {
            for step in 1..=2 {
                let target = nodes[(index + step) % nodes.len()];
                test_support::add_edge(&db, *node, target, "KNOWS").await;
            }
        }
        let rows = nodes
            .iter()
            .map(|id| ExecutionRow::current(ElementRef::Node(*id)))
            .collect::<Vec<_>>();
        for output in [ir::ExpandOutput::Nodes, ir::ExpandOutput::Edges] {
            for label in [
                ir::ExpandLabelPlan::Any,
                ir::ExpandLabelPlan::Label(test_support::name("KNOWS")),
            ] {
                let plan = ir::ExpandPlan {
                    direction: ir::ExpandDirection::Out,
                    label,
                    output,
                };
                // Each parent has two neighbors: a bound of three takes the
                // first parent alone, and decodes the second to find so. A
                // bound of four takes the first two, whose IDs total it
                // exactly, and decodes the third.
                for (ids, parents) in [(3, 1), (4, 2)] {
                    let context = ExecutionContext::new(&db, context::ParamBindings::default());
                    let edge_label = context.edge_output_label(&plan.label).await.unwrap();
                    let expanded = context
                        .expansion_batch(
                            &rows,
                            &plan,
                            edge_label.as_ref(),
                            Some(Bound {
                                ids,
                                row_bytes: usize::MAX,
                            }),
                            &Scans::default(),
                        )
                        .await
                        .unwrap();
                    assert_eq!(expanded.len(), parents, "{plan:?} {ids}");
                    assert!(
                        expanded.iter().all(|ids| ids.as_ref().unwrap().len() == 2),
                        "{plan:?} {ids}"
                    );
                    assert_eq!(
                        context.pull_work.snapshot().neighbor_decodes,
                        parents + 1,
                        "{plan:?} {ids}"
                    );
                    // Unbounded, every parent is decoded once.
                    let expanded = context
                        .expansion_batch(&rows, &plan, edge_label.as_ref(), None, &Scans::default())
                        .await
                        .unwrap();
                    assert_eq!(expanded.len(), rows.len(), "{plan:?}");
                    assert_eq!(
                        context.pull_work.snapshot().neighbor_decodes,
                        parents + 1 + rows.len(),
                        "{plan:?}"
                    );
                }
            }
        }
        db.close().await.unwrap();
    }

    /// A bounded batch reads its parents' neighbor rows in key order only
    /// until one takes their bytes past the bound, by scan or by point gets,
    /// and expands only its leading parents whose rows it read: at least the
    /// first, whose row it reads alone when it lies past the others. What it
    /// expands is the unbounded batch's leading parents' expansion.
    #[tokio::test]
    async fn a_batch_reads_neighbor_rows_only_within_its_byte_bound() {
        let db = test_support::open_db("access-expand-row-bytes").await;
        let mut nodes = Vec::new();
        for index in 0..8 {
            nodes.push(test_support::add_user(&db, &format!("node-{index}")).await);
        }
        for (index, node) in nodes.iter().enumerate() {
            for step in 1..=2 {
                let target = nodes[(index + step) % nodes.len()];
                test_support::add_edge(&db, *node, target, "KNOWS").await;
            }
        }
        // The adjacency rows' sizes, in node order.
        let sizes = {
            let context = ExecutionContext::new(&db, context::ParamBindings::default());
            let mut sizes = Vec::new();
            for node in &nodes {
                let key = context
                    .storage_key(keys::DataKeyKind::Adjacency(keys::AdjacencyKey::new(*node)));
                sizes.push(context.get_raw(&key).await.unwrap().unwrap().len());
            }
            sizes
        };
        let ascending = nodes
            .iter()
            .map(|id| ExecutionRow::current(ElementRef::Node(*id)))
            .collect::<Vec<_>>();
        let descending = ascending.iter().rev().cloned().collect::<Vec<_>>();
        let knows = || ir::ExpandLabelPlan::Label(test_support::name("KNOWS"));
        for (label, direction, output) in [
            (
                ir::ExpandLabelPlan::Any,
                ir::ExpandDirection::Out,
                ir::ExpandOutput::Nodes,
            ),
            (
                ir::ExpandLabelPlan::Any,
                ir::ExpandDirection::Both,
                ir::ExpandOutput::Edges,
            ),
            (knows(), ir::ExpandDirection::Both, ir::ExpandOutput::Nodes),
            (knows(), ir::ExpandDirection::In, ir::ExpandOutput::Edges),
        ] {
            let plan = ir::ExpandPlan {
                direction,
                label,
                output,
            };
            for write_scope in [false, true] {
                let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
                let budget = crate::query_resources::Budget::new(1024 * 1024);
                context.row_memory = Some(budget.clone());
                if write_scope {
                    context.enable_request_write_scope().await.unwrap();
                } else {
                    context.enable_request_read_view().await.unwrap();
                }
                let label = match plan.output {
                    ir::ExpandOutput::Nodes => None,
                    ir::ExpandOutput::Edges => {
                        context.edge_output_label(&plan.label).await.unwrap()
                    }
                };
                for rows in [&ascending, &descending] {
                    let unbounded = context
                        .expansion_batch(rows, &plan, label.as_ref(), None, &Scans::default())
                        .await
                        .unwrap()
                        .into_iter()
                        .map(Result::unwrap)
                        .collect::<Vec<_>>();
                    for row_bytes in [0, 1, sizes[0], sizes[0] + sizes[1], 512, usize::MAX] {
                        let before = budget.reads();
                        // Without pauses: one lets concurrent point gets past
                        // the bound start, which are read and dropped.
                        let expanded = tokio::task::unconstrained(context.expansion_batch(
                            rows,
                            &plan,
                            label.as_ref(),
                            Some(Bound {
                                ids: usize::MAX,
                                row_bytes,
                            }),
                            &Scans::default(),
                        ))
                        .await
                        .unwrap()
                        .into_iter()
                        .map(Result::unwrap)
                        .collect::<Vec<_>>();
                        let reads = budget.reads();
                        let case = format!("{plan:?} {write_scope} {row_bytes}");
                        assert!(!expanded.is_empty(), "{case}");
                        assert_eq!(expanded, unbounded[..expanded.len()], "{case}");
                        if row_bytes == usize::MAX {
                            assert_eq!(expanded.len(), rows.len(), "{case}");
                        }
                        if rows == &descending && row_bytes == 0 {
                            // The first row read lies before the first
                            // parent's, which is read alone.
                            assert_eq!(expanded.len(), 1, "{case}");
                        }
                        // Adjacency rows are read in node order up to the one
                        // that takes their bytes past the bound.
                        if rows == &ascending && plan.label == ir::ExpandLabelPlan::Any {
                            let read = sizes
                                .iter()
                                .scan(0, |bytes, size| {
                                    let reached = *bytes <= row_bytes;
                                    *bytes += size;
                                    Some(reached)
                                })
                                .take_while(|reached| *reached)
                                .count();
                            assert_eq!(expanded.len(), read, "{case}");
                            if plan.output == ir::ExpandOutput::Nodes {
                                let point_gets = reads.point_gets - before.point_gets;
                                let scan_rows = reads.scan_rows - before.scan_rows;
                                assert!(point_gets + scan_rows <= read + 1, "{case}");
                            }
                        }
                    }
                }
                drop(label);
                if write_scope {
                    context.abort_request_write_scope();
                } else {
                    context.close_request_read_view().unwrap();
                }
                assert_eq!(budget.available(), 1024 * 1024);
            }
        }
        db.close().await.unwrap();
    }

    /// An edge batch charges each parent's edge IDs to the row budget while it
    /// collects them from its pair rows, not only each pair row while it
    /// decodes: many small pair rows of IDs far apart collect into far more
    /// than any one of them, and the budget's peak holds them all. The charge
    /// is released with the batch.
    #[tokio::test]
    async fn edge_ids_collect_under_the_row_budget() {
        use crate::encoding::v2::values::indexes::equality::SecondaryEqualityBitmapValue;

        const TARGETS: u64 = 200;
        const PER_PAIR: u64 = 10;
        let db = test_support::open_db("access-expand-edge-ids-budget").await;
        let hub = test_support::add_user(&db, "hub").await;
        let mut targets = Vec::new();
        for index in 0..TARGETS {
            let target = test_support::add_user(&db, &format!("target-{index}")).await;
            test_support::add_edge(&db, hub, target, "KNOWS").await;
            targets.push(target);
        }
        let context = ExecutionContext::new(&db, context::ParamBindings::default());
        // Each pair row holds IDs of its own 64K containers.
        let mut expected = roaring::RoaringTreemap::new();
        for (index, target) in (0..).zip(&targets) {
            let ids = (0..PER_PAIR)
                .map(|id| (index * PER_PAIR + id) << 16)
                .collect::<roaring::RoaringTreemap>();
            expected |= &ids;
            db.inner_db()
                .put(
                    context.storage_key(keys::DataKeyKind::EdgePairIndex(
                        keys::EdgePairIndexKey::new(hub, *target),
                    )),
                    SecondaryEqualityBitmapValue::new(ids).encode(),
                )
                .await
                .unwrap();
        }
        let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
        let budget = crate::query_resources::Budget::new(256 * 1024 * 1024);
        context.row_memory = Some(budget.clone());
        context.enable_request_read_view().await.unwrap();
        let plan = ir::ExpandPlan {
            direction: ir::ExpandDirection::Out,
            label: ir::ExpandLabelPlan::Any,
            output: ir::ExpandOutput::Edges,
        };
        let label = context.edge_output_label(&plan.label).await.unwrap();
        let expanded = context
            .expansion_batch(
                &[ExecutionRow::current(ElementRef::Node(hub))],
                &plan,
                label.as_ref(),
                None,
                &Scans::default(),
            )
            .await
            .unwrap();
        let [Ok(ids)] = expanded.as_slice() else {
            panic!("{expanded:?}");
        };
        assert_eq!(*ids, expected.iter().collect::<Vec<_>>());
        // A container of the collected IDs is charged at least 4 KiB.
        let containers = usize::try_from(TARGETS * PER_PAIR).unwrap();
        assert!(
            budget.peak() >= containers * 4096,
            "peak {} under {containers} containers",
            budget.peak()
        );
        drop((expanded, label));
        context.close_request_read_view().unwrap();
        assert_eq!(budget.available(), 256 * 1024 * 1024);
        db.close().await.unwrap();
    }

    /// A store whose label rows lie under their retired hash keys, as before
    /// the label identity migration, expands by label as the same graph does
    /// under exact keys: batches read the hash-keyed rows, node-major as the
    /// exact ones, by scan and by point gets.
    #[tokio::test]
    async fn hash_keyed_label_rows_expand_as_exact_ones() {
        const PATH: &str = "access-expand-hash-label-rows";
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = HelixDB::open_with_object_store_and_config(
            PATH,
            Arc::clone(&store),
            config::DbConfig::new().with_migration_tuning(
                config::MigrationTuning::default()
                    .with_worker_mode(config::MigrationWorkerMode::Disabled),
            ),
        )
        .await
        .unwrap();
        let rows = fixture_rows(&db).await;
        let mut plans = Vec::new();
        for direction in [
            ir::ExpandDirection::Out,
            ir::ExpandDirection::In,
            ir::ExpandDirection::Both,
        ] {
            for output in [ir::ExpandOutput::Nodes, ir::ExpandOutput::Edges] {
                plans.push(ir::ExpandPlan {
                    direction,
                    label: ir::ExpandLabelPlan::Label(test_support::name("KNOWS")),
                    output,
                });
            }
        }
        let mut expected = Vec::new();
        {
            let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
            context.enable_request_read_view().await.unwrap();
            assert_eq!(
                context.label_row_layout().unwrap(),
                crate::index_lifecycle::repository::LabelRowLayout::Exact
            );
            for plan in &plans {
                let expanded = context
                    .expand(ExecutionValue::Stream(rows.clone()), plan)
                    .await
                    .unwrap();
                assert_ne!(expanded, ExecutionValue::Stream(Vec::new()), "{plan:?}");
                expected.push(expanded);
            }
            context.close_request_read_view().unwrap();
        }
        crate::migrations::LabelStage::rewind(&db.inner_db()).await;
        db.close().await.unwrap();

        let reader = HelixDB::open_reader_with_object_store_for_tests(PATH, store)
            .await
            .unwrap();
        let mut context = ExecutionContext::new(&reader, context::ParamBindings::default());
        context.enable_request_read_view().await.unwrap();
        assert_eq!(
            context.label_row_layout().unwrap(),
            crate::index_lifecycle::repository::LabelRowLayout::Hash
        );
        for (plan, expected) in plans.iter().zip(expected) {
            assert_eq!(
                context
                    .expand(ExecutionValue::Stream(rows.clone()), plan)
                    .await
                    .unwrap(),
                expected,
                "{plan:?}"
            );
            // Each parent alone, read with a point get, expands the same.
            let label = match plan.output {
                ir::ExpandOutput::Nodes => None,
                ir::ExpandOutput::Edges => context.edge_output_label(&plan.label).await.unwrap(),
            };
            let mut alone = Vec::new();
            for row in &rows {
                for id in context
                    .expansion_batch(
                        std::slice::from_ref(row),
                        plan,
                        label.as_ref(),
                        None,
                        &Scans::default(),
                    )
                    .await
                    .unwrap()
                    .pop()
                    .unwrap()
                    .unwrap()
                {
                    let mut next = row.clone();
                    next.set_current(match plan.output {
                        ir::ExpandOutput::Nodes => ElementRef::Node(id),
                        ir::ExpandOutput::Edges => ElementRef::Edge(id),
                    });
                    alone.push(next);
                }
            }
            assert_eq!(ExecutionValue::Stream(alone), expected, "{plan:?}");
        }
        context.close_request_read_view().unwrap();
        reader.close().await.unwrap();
    }

    /// Under a row budget too small to decode a batch's neighbor or pair
    /// rows, the batch fails as a whole with the memory error, as a read that
    /// does not fit does: no parent is reported as a row that does not
    /// decode. Every budget either expands the batch exactly or fails so.
    #[tokio::test]
    async fn a_batch_out_of_memory_fails_whole() {
        use crate::encoding::v2::values::indexes::equality::SecondaryEqualityBitmapValue;

        let db = test_support::open_db("access-expand-out-of-memory").await;
        let hub = test_support::add_user(&db, "hub").await;
        let mut targets = Vec::new();
        for index in 0..2 {
            targets.push(test_support::add_user(&db, &format!("target-{index}")).await);
        }
        let mut expected = Vec::new();
        for target in &targets {
            expected.push(test_support::add_edge(&db, hub, *target, "KNOWS").await);
        }
        // Many incoming edges: the hub's adjacency row decodes far larger
        // than its two outgoing pairs.
        for index in 0..300 {
            let source = test_support::add_user(&db, &format!("source-{index}")).await;
            test_support::add_edge(&db, source, hub, "FOLLOWS").await;
        }
        let context = ExecutionContext::new(&db, context::ParamBindings::default());
        // A pair row of many edges of other labels, which the label filter
        // drops but decoding must hold.
        let mut edges = (0..20_000u64)
            .map(|index| 1_000_000 + 7 * index)
            .collect::<roaring::RoaringTreemap>();
        edges.insert(expected[0]);
        let any = (&edges | &[expected[1]].into_iter().collect())
            .iter()
            .collect::<Vec<_>>();
        db.inner_db()
            .put(
                context.storage_key(keys::DataKeyKind::EdgePairIndex(
                    keys::EdgePairIndexKey::new(hub, targets[0]),
                )),
                SecondaryEqualityBitmapValue::new(edges.clone()).encode(),
            )
            .await
            .unwrap();
        let rows = [ExecutionRow::current(ElementRef::Node(hub))];
        for label in [
            ir::ExpandLabelPlan::Any,
            ir::ExpandLabelPlan::Label(test_support::name("KNOWS")),
        ] {
            let plan = ir::ExpandPlan {
                direction: ir::ExpandDirection::Out,
                label,
                output: ir::ExpandOutput::Edges,
            };
            let mut outcomes = BTreeSet::new();
            for budget in (0..=256 * 1024).step_by(256) {
                let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
                let edge_label = context.edge_output_label(&plan.label).await.unwrap();
                context.row_memory = Some(crate::query_resources::Budget::new(budget));
                context.enable_request_read_view().await.unwrap();
                let expanded = context
                    .expansion_batch(
                        &rows,
                        &plan,
                        edge_label.as_ref(),
                        Some(Bound {
                            ids: 1024,
                            row_bytes: usize::MAX,
                        }),
                        &Scans::default(),
                    )
                    .await;
                match expanded {
                    Ok(expanded) => {
                        let [Ok(ids)] = expanded.as_slice() else {
                            panic!("{plan:?} {budget}: {expanded:?}");
                        };
                        let wanted = match plan.label {
                            ir::ExpandLabelPlan::Any => &any,
                            ir::ExpandLabelPlan::Label(_) => &expected,
                        };
                        assert_eq!(ids, wanted, "{plan:?} {budget}");
                        outcomes.insert("expanded");
                    }
                    Err(HelixDbError::QueryMemoryLimitExceeded) => {
                        outcomes.insert("out of memory");
                    }
                    Err(error) => panic!("{plan:?} {budget}: {error:?}"),
                }
                context.close_request_read_view().unwrap();
            }
            assert_eq!(
                outcomes,
                BTreeSet::from(["expanded", "out of memory"]),
                "{plan:?}"
            );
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
