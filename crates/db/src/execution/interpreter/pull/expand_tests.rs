//! Pull expansion contracts: growing batches, row order and per-parent error
//! order, each checked against the materialized expansion.
use super::*;
use crate::encoding::keys;

/// `count` users in a ring of `KNOWS` edges, each to the next.
async fn ring(database: &str, count: usize) -> (crate::HelixDB, Vec<u64>) {
    let db = test_support::open_db(database).await;
    let mut nodes = Vec::with_capacity(count);
    for index in 0..count {
        nodes.push(test_support::add_user(&db, &format!("node-{index}")).await);
    }
    for (index, node) in nodes.iter().enumerate() {
        test_support::add_edge(&db, *node, nodes[(index + 1) % count], "KNOWS").await;
    }
    (db, nodes)
}

fn rows(nodes: &[u64]) -> Vec<ExecutionRow> {
    nodes
        .iter()
        .map(|id| ExecutionRow::current(ElementRef::Node(*id)))
        .collect()
}

fn expansion<'a>(plan: &'a ir::ExpandPlan, rows: Vec<ExecutionRow>) -> Expand<'a> {
    Expand::new(
        plan,
        Box::new(Cursor::materialized(ExecutionValue::Stream(rows)).unwrap()),
    )
}

/// Pull up to `take` rows, stopping at the first error.
async fn pull(
    ctx: &mut ExecutionContext<'_>,
    expand: &mut Expand<'_>,
    take: usize,
) -> (Vec<ExecutionRow>, Option<HelixDbError>) {
    let mut rows = Vec::new();
    while rows.len() < take {
        match expand.next(ctx).await {
            Ok(Some(item)) => rows.extend(ctx.stream_rows(item, "test").unwrap()),
            Ok(None) => break,
            Err(error) => return (rows, Some(error)),
        }
    }
    (rows, None)
}

fn plan(label: ir::ExpandLabelPlan, output: ir::ExpandOutput) -> ir::ExpandPlan {
    ir::ExpandPlan {
        direction: ir::ExpandDirection::Out,
        label,
        output,
    }
}

/// A consumer that stops within the rows of the first `n` parents pulls the
/// parents of the batches 1, 2, 4, ... that cover them: fewer than `2n`.
#[tokio::test]
async fn growing_batches_pull_fewer_than_twice_the_needed_parents() {
    let (db, nodes) = ring("pull-expand-growing-batches", 40).await;
    let plan = plan(ir::ExpandLabelPlan::Any, ir::ExpandOutput::Nodes);
    for take in 1..=nodes.len() {
        let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        let mut expand = expansion(&plan, rows(&nodes));
        let (pulled, error) = pull(&mut ctx, &mut expand, take).await;
        assert!(error.is_none());
        assert_eq!(pulled.len(), take);
        let parents = ctx.pull_work.snapshot().expansion_parents;
        let covering = (take + 1).next_power_of_two() - 1;
        assert_eq!(parents, covering.min(nodes.len()), "{take}");
        assert!(parents < 2 * take, "{take}");
    }
    db.close().await.unwrap();
}

/// A batch that expands to more IDs than the bound halves the next one,
/// down to one parent; one within it doubles the next.
#[tokio::test]
async fn batches_of_many_ids_halve_the_next_batch() {
    let db = test_support::open_db("pull-expand-halving-batches").await;
    let mut nodes = Vec::new();
    for index in 0..8 {
        nodes.push(test_support::add_user(&db, &format!("node-{index}")).await);
    }
    // Every node knows the four after it.
    for (index, node) in nodes.iter().enumerate() {
        for step in 1..=4 {
            let target = nodes[(index + step) % nodes.len()];
            test_support::add_edge(&db, *node, target, "KNOWS").await;
        }
    }
    let plan = plan(ir::ExpandLabelPlan::Any, ir::ExpandOutput::Nodes);
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let mut expand = expansion(&plan, rows(&nodes));
    expand.batch_ids = 6;
    let mut sizes = Vec::new();
    loop {
        let before = ctx.pull_work.snapshot().expansion_parents;
        let (pulled, error) = pull(&mut ctx, &mut expand, 1).await;
        assert!(error.is_none());
        if pulled.is_empty() {
            break;
        }
        let read = ctx.pull_work.snapshot().expansion_parents - before;
        if read > 0 {
            sizes.push(read);
        }
    }
    // Four IDs double the next batch; eight halve it.
    assert_eq!(sizes, vec![1, 2, 1, 2, 1, 1]);
    db.close().await.unwrap();
}

/// Under a row-memory budget each batch holds one parent.
#[tokio::test]
async fn budgeted_batches_hold_one_parent() {
    let (db, nodes) = ring("pull-expand-budgeted-batches", 8).await;
    let plan = plan(ir::ExpandLabelPlan::Any, ir::ExpandOutput::Nodes);
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    ctx.row_memory = Some(crate::query_resources::Budget::new(1024 * 1024));
    let mut expand = expansion(&plan, rows(&nodes));
    let (pulled, error) = pull(&mut ctx, &mut expand, 5).await;
    assert!(error.is_none());
    assert_eq!(pulled.len(), 5);
    assert_eq!(ctx.pull_work.snapshot().expansion_parents, 5);
    db.close().await.unwrap();
}

/// Across growing and full batches, with repeated parents, the cursor emits
/// exactly the rows the materialized expansion does, for every direction,
/// label and output, and for edge parents.
#[tokio::test]
async fn rows_match_the_materialized_expansion_across_full_batches() {
    let (db, nodes) = ring("pull-expand-materialized-oracle", 30).await;
    // More parents than the growing batches and two full ones hold.
    let parents = rows(&nodes)
        .into_iter()
        .cycle()
        .take(2 * BATCH_ROWS + BATCH_ROWS / 2 + 7)
        .collect::<Vec<_>>();
    let edge_rows = {
        let ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        let ExecutionValue::Stream(edges) = ctx
            .expand(
                ExecutionValue::Stream(rows(&nodes)),
                &plan(ir::ExpandLabelPlan::Any, ir::ExpandOutput::Edges),
            )
            .await
            .unwrap()
        else {
            unreachable!("expansion emits rows")
        };
        edges
    };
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
            for (output, input) in [
                (ir::ExpandOutput::Nodes, parents.clone()),
                (ir::ExpandOutput::Edges, parents.clone()),
                (ir::ExpandOutput::Nodes, edge_rows.clone()),
            ] {
                let plan = ir::ExpandPlan {
                    direction,
                    label: label.clone(),
                    output,
                };
                let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
                ctx.enable_request_read_view().await.unwrap();
                let expected = ctx
                    .expand(ExecutionValue::Stream(input.clone()), &plan)
                    .await
                    .unwrap();
                let mut expand = expansion(&plan, input.clone());
                let (pulled, error) = pull(&mut ctx, &mut expand, usize::MAX).await;
                assert!(error.is_none(), "{plan:?}");
                assert_eq!(ExecutionValue::Stream(pulled), expected, "{plan:?}");
                ctx.close_request_read_view().unwrap();
            }
        }
    }
    db.close().await.unwrap();
}

/// Writes an adjacency row that does not decode for `node`.
async fn corrupt(db: &crate::HelixDB, node: u64) {
    db.inner_db()
        .put(
            keys::DataKey::Data {
                scope: keys::scope::DataScope::LegacyUnscoped,
                kind: keys::DataKeyKind::Adjacency(keys::AdjacencyKey::new(node)),
            }
            .to_bytes(),
            bytes::Bytes::from_static(b"corrupt"),
        )
        .await
        .unwrap();
}

/// A parent whose rows do not decode fails after the rows of the parents
/// before it, including those of its own batch, and a consumer that stops
/// earlier never sees its error.
#[tokio::test]
async fn a_failing_parent_fails_after_the_rows_before_it() {
    let (db, nodes) = ring("pull-expand-parent-error-order", 4).await;
    corrupt(&db, nodes[2]).await;
    let plan = plan(ir::ExpandLabelPlan::Any, ir::ExpandOutput::Nodes);
    // Batches: [0], then [1, 2] with the failing parent second, then [3].
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let mut expand = expansion(&plan, rows(&nodes));
    let (pulled, error) = pull(&mut ctx, &mut expand, 2).await;
    assert!(error.is_none());
    assert_eq!(
        pulled
            .iter()
            .map(|row| row.current.clone())
            .collect::<Vec<_>>(),
        vec![
            Some(ElementRef::Node(nodes[1])),
            Some(ElementRef::Node(nodes[2]))
        ]
    );
    let (rest, error) = pull(&mut ctx, &mut expand, usize::MAX).await;
    assert!(rest.is_empty());
    assert!(matches!(error, Some(HelixDbError::Encoding(_))));
    db.close().await.unwrap();
}

/// An input error ends a batch: the rows of the parents pulled before it
/// are emitted first, then the error.
#[tokio::test]
async fn an_input_error_follows_the_rows_of_the_parents_before_it() {
    let (db, nodes) = ring("pull-expand-input-error-order", 4).await;
    corrupt(&db, nodes[2]).await;
    let any = plan(ir::ExpandLabelPlan::Any, ir::ExpandOutput::Nodes);
    let knows = plan(
        ir::ExpandLabelPlan::Label(test_support::name("KNOWS")),
        ir::ExpandOutput::Nodes,
    );
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    // The inner expansion reads adjacency rows: it yields the neighbors of 0
    // and 1, then fails at 2. The outer one reads label rows, which decode:
    // its second batch pulls 2, the neighbor of 1, then the error.
    let inner = expansion(&any, rows(&nodes));
    let mut outer = Expand::new(
        &knows,
        Box::new(Cursor {
            shape: value::Shape::Rows,
            node: Node::Expand(Box::new(inner)),
            produced_rows: 0,
            row_mode: false,
            name: "inner expand",
        }),
    );
    let (pulled, error) = pull(&mut ctx, &mut outer, usize::MAX).await;
    assert_eq!(
        pulled
            .iter()
            .map(|row| row.current.clone())
            .collect::<Vec<_>>(),
        vec![
            Some(ElementRef::Node(nodes[2])),
            Some(ElementRef::Node(nodes[3]))
        ]
    );
    assert!(matches!(error, Some(HelixDbError::Encoding(_))));
    db.close().await.unwrap();
}
