//! `$id` filters read only the elements they name.
//!
//! A source filter `$id == v` or `$id IN [...]` over every node or edge, or
//! over one label, is planned as point reads of the listed IDs with the label
//! checked on each record read. These tests run the planned queries against
//! two graphs of very different sizes: each returns what the same filter
//! returns when it scans, and reads the same keys, without a scan or a label
//! bitmap, in both graphs.

use super::*;
use crate::query_resources::Budget;
use helix_ast::batch::{read_batch, ReadBatch};
use helix_ast::traversal::{g, ReadOnly, Traversal, TraversalState};
use helix_ast::value::PropertyValue;
use helix_planner::planning;

fn batch<S: TraversalState>(traversal: Traversal<S, ReadOnly>) -> ReadBatch {
    read_batch()
        .var_as("result", traversal)
        .returning(["result"])
}

/// What one request returned, sorted, and the reads it made.
#[derive(Debug, PartialEq)]
struct Outcome {
    result: Vec<u64>,
    /// Keys read by point, rows scanned, and `$label` bitmaps decoded.
    reads: (usize, usize, usize),
}

async fn run(db: &HelixDB, batch: &ReadBatch, params: &context::ParamBindings) -> Outcome {
    let plan = planning::plan_read_batch(batch, &db.planner_context(params.clone())).unwrap();
    let label_reads = || {
        db.inner
            .label_domain_reads
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let labels_before = label_reads();
    let mut ctx = ExecutionContext::new(db, params.clone());
    ctx.row_memory = Some(Budget::new(64 * 1024 * 1024));
    ctx.enable_request_read_view().await.unwrap();
    ctx.execute_steps(
        plan.steps(),
        plan.execution_order(),
        plan.root(),
        plan.execution_program(),
    )
    .await
    .unwrap();
    let value = ctx
        .finish(plan.root(), &exec::ExecutableReturns::None)
        .unwrap()
        .last
        .expect("the batch returns its result");
    let mut result = match value {
        ExecutionValue::Stream(rows) => rows
            .into_iter()
            .map(|row| row.current.expect("an element row").id())
            .collect(),
        ExecutionValue::Count(count) => vec![u64::try_from(count).unwrap()],
        other @ (ExecutionValue::FoldedStream(_)
        | ExecutionValue::Bool(_)
        | ExecutionValue::Scalars(_)
        | ExecutionValue::IndexDdlReceipt(_)
        | ExecutionValue::IndexOperationStatus(_)) => panic!("unexpected result {other:?}"),
    };
    result.sort_unstable();
    let reads = ctx.row_budget().reads();
    Outcome {
        result,
        reads: (
            reads.point_gets + reads.multi_get_keys,
            reads.scan_rows,
            label_reads() - labels_before,
        ),
    }
}

/// The IDs of the first three elements `MATCH` finds, in ID order.
async fn first_ids(db: &HelixDB, pattern: &str, element: &str) -> Vec<i64> {
    db.cypher(crate::cypher::Request::new(format!(
        "MATCH {pattern} RETURN id({element}) AS id ORDER BY id LIMIT 3"
    )))
    .await
    .unwrap()
    .rows
    .iter()
    .map(|row| row[0].as_i64().unwrap())
    .collect()
}

/// The ID test `predicate` under `label`, if any, as a node or edge source,
/// a count, or a node source filtered after it starts.
fn shapes(element: &str, label: Option<&str>, predicate: &Predicate) -> Vec<ReadBatch> {
    let labeled = |predicate: Predicate| match label {
        Some(label) => Predicate::and(vec![Predicate::eq("$label", label), predicate]),
        None => predicate,
    };
    match element {
        "node" => vec![
            batch(g().n_where(labeled(predicate.clone()))),
            batch(g().n_where(labeled(predicate.clone())).count()),
            batch(
                g().n(helix_ast::graph::NodeRef::All)
                    .where_(labeled(predicate.clone())),
            ),
            // A window counts the elements that exist, not the IDs listed.
            batch(g().n_where(labeled(predicate.clone())).range(0, 1)),
            batch(g().n_where(labeled(predicate.clone())).range(1, 3)),
            batch(g().n_where(labeled(predicate.clone())).skip(1)),
            batch(g().n_where(labeled(predicate.clone())).limit(2).count()),
        ],
        _ => vec![
            batch(g().e_where(labeled(predicate.clone()))),
            batch(g().e_where(labeled(predicate.clone())).count()),
            batch(g().e_where(labeled(predicate.clone())).range(0, 1)),
            batch(g().e_where(labeled(predicate.clone())).skip(1)),
        ],
    }
}

/// `predicate` written so that no point read can decide it: an `OR` with a
/// test no ID passes, which the source evaluates on every element it scans.
fn scanned(predicate: &Predicate) -> Predicate {
    Predicate::or(vec![predicate.clone(), Predicate::eq("$id", "never")])
}

#[tokio::test]
async fn id_filters_read_only_named_elements_whatever_the_graph_size() {
    let mut per_size = Vec::new();
    for (name, size) in [
        ("id-point-reads-small", 10),
        ("id-point-reads-large", 1_500),
    ] {
        let db = test_support::open_db(name).await;
        db.cypher(crate::cypher::Request::new(format!(
            "UNWIND range(0, {size}) AS i \
             CREATE (:Item {{k: i}})-[:R {{k: i}}]->(o:Other {{k: i}}), (o)-[:S]->(o)"
        )))
        .await
        .unwrap();
        let items = first_ids(&db, "(n:Item)", "n").await;
        let others = first_ids(&db, "(n:Other)", "n").await;
        let rs = first_ids(&db, "()-[r:R]->()", "r").await;
        let ss = first_ids(&db, "()-[r:S]->()", "r").await;
        // A deleted node and its edge are not returned, nor counted by a
        // window: they are the lowest listed IDs.
        db.cypher(crate::cypher::Request::new(format!(
            "MATCH (n) WHERE id(n) = {} DETACH DELETE n",
            items[0]
        )))
        .await
        .unwrap();
        let missing = 9_000_000;
        let lists = [
            (
                "node",
                vec![
                    items[0], items[1], items[1], others[0], items[2], -3, missing,
                ],
            ),
            ("edge", vec![rs[0], rs[1], rs[1], ss[0], -3, missing]),
        ];
        let mut outcomes = Vec::new();
        for (element, listed) in lists {
            let one = listed[0];
            let params = context::ParamBindings::default()
                .with_value(test_support::name("id"), PropertyValue::I64(one))
                .with_value(
                    test_support::name("ids"),
                    PropertyValue::I64Array(listed.clone()),
                );
            let predicates = [
                Predicate::eq("$id", one),
                Predicate::eq("$id", missing),
                Predicate::eq_param("$id", "id"),
                Predicate::is_in("$id", PropertyValue::I64Array(listed.clone())),
                Predicate::is_in(
                    "$id",
                    PropertyValue::Array(listed.iter().copied().map(PropertyValue::I64).collect()),
                ),
                Predicate::is_in_param("$id", "ids"),
                Predicate::is_in("$id", PropertyValue::I64Array(Vec::new())),
            ];
            let labels: [Option<&str>; 3] = match element {
                "node" => [None, Some("Item"), Some("Other")],
                _ => [None, Some("R"), Some("S")],
            };
            for predicate in &predicates {
                for label in labels {
                    for (direct, reference) in shapes(element, label, predicate)
                        .into_iter()
                        .zip(shapes(element, label, &scanned(predicate)))
                    {
                        let outcome = run(&db, &direct, &params).await;
                        let expected = run(&db, &reference, &params).await;
                        let case = format!("{element} {label:?} {predicate:?}");
                        assert_eq!(outcome.result, expected.result, "{case}");
                        assert_eq!(outcome.reads.1, 0, "{case}: scanned {outcome:?}");
                        assert_eq!(outcome.reads.2, 0, "{case}: label bitmap {outcome:?}");
                        // Each listed element and its record, never more.
                        assert!(outcome.reads.0 <= 2 * listed.len(), "{case}: {outcome:?}");
                        outcomes.push(outcome.reads);
                    }
                }
            }
        }
        per_size.push(outcomes);
        db.close().await.unwrap();
    }
    // The same requests read the same keys whatever the size of the graph.
    assert_eq!(per_size[0], per_size[1]);
}

/// A list wider than one record batch could read far more than a small label
/// holds, so it keeps the label scan: each shape returns what the scan
/// returns and reads the label's nodes, not every listed ID.
#[tokio::test]
async fn wide_id_lists_over_a_small_label_scan_the_label() {
    let db = test_support::open_db("id-point-reads-wide").await;
    for text in [
        "UNWIND range(0, 599) AS i CREATE (:Item {k: i})",
        "UNWIND range(0, 19) AS i CREATE (:Tag {k: i})",
    ] {
        db.cypher(crate::cypher::Request::new(text)).await.unwrap();
    }
    let all = db
        .cypher(crate::cypher::Request::new("MATCH (n) RETURN id(n) AS id"))
        .await
        .unwrap()
        .rows
        .iter()
        .map(|row| row[0].as_i64().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(all.len(), 620);
    assert!(all.len() > helix_planner::ir::ElementIds::MAX_FILTER_POINT_READS);
    let params = context::ParamBindings::default().with_value(
        test_support::name("ids"),
        PropertyValue::I64Array(all.clone()),
    );
    for predicate in [
        Predicate::is_in("$id", PropertyValue::I64Array(all.clone())),
        Predicate::is_in_param("$id", "ids"),
    ] {
        for (direct, reference) in shapes("node", Some("Tag"), &predicate)
            .into_iter()
            .zip(shapes("node", Some("Tag"), &scanned(&predicate)))
        {
            let outcome = run(&db, &direct, &params).await;
            let expected = run(&db, &reference, &params).await;
            assert_eq!(outcome.result, expected.result, "{predicate:?}");
            // The 20 tags and their records, never the 620 listed IDs.
            assert!(outcome.reads.0 <= 2 * 20 + 8, "{predicate:?}: {outcome:?}");
        }
    }
    let tags = run(
        &db,
        &batch(g().n_where(Predicate::and(vec![
            Predicate::eq("$label", "Tag"),
            Predicate::is_in("$id", PropertyValue::I64Array(all)),
        ]))),
        &params,
    )
    .await;
    assert_eq!(tags.result.len(), 20);
    db.close().await.unwrap();
}

/// Beside a conjunct a selective index serves, a list of more than
/// [`helix_planner::ir::ElementIds::MAX_POINT_READS_BESIDE_INDEX`] IDs reads
/// the few records the index names, not every listed ID; a shorter list
/// point reads its IDs without the index. Both return what the scan returns.
#[tokio::test]
async fn id_lists_beside_a_selective_index_read_the_fewer_records() {
    let db = test_support::open_db_with_config(
        test_support::in_memory_config("id-point-reads-index").with_equality_index("Item", "city"),
    )
    .await;
    for text in [
        "UNWIND range(0, 596) AS i CREATE (:Item {k: i, city: 'Y'})",
        "UNWIND range(0, 2) AS i CREATE (:Item {k: i, city: 'X'})",
    ] {
        db.cypher(crate::cypher::Request::new(text)).await.unwrap();
    }
    let ids = |text: &'static str| {
        let db = &db;
        async move {
            let mut ids = db
                .cypher(crate::cypher::Request::new(text))
                .await
                .unwrap()
                .rows
                .iter()
                .map(|row| row[0].as_i64().unwrap())
                .collect::<Vec<_>>();
            ids.sort_unstable();
            ids
        }
    };
    let others = ids("MATCH (n:Item {city: 'Y'}) RETURN id(n) AS id").await;
    let xs = ids("MATCH (n:Item {city: 'X'}) RETURN id(n) AS id").await;
    assert_eq!((others.len(), xs.len()), (597, 3));
    let short = helix_planner::ir::ElementIds::MAX_POINT_READS_BESIDE_INDEX;
    let params = context::ParamBindings::default();
    for (listed, expected) in [
        // Every X node among 200 listed IDs: the index names three.
        (
            [&xs[..], &others[..197]].concat(),
            xs.iter().map(|id| u64::try_from(*id).unwrap()).collect(),
        ),
        // One X node among a short list: its IDs are read.
        (
            [&xs[..1], &others[..short - 1]].concat(),
            vec![u64::try_from(xs[0]).unwrap()],
        ),
    ] {
        let predicate = Predicate::and(vec![
            Predicate::eq("$label", "Item"),
            Predicate::is_in("$id", PropertyValue::I64Array(listed.clone())),
            Predicate::eq("city", "X"),
        ]);
        let outcome = run(&db, &batch(g().n_where(predicate.clone())), &params).await;
        let scan = run(&db, &batch(g().n_where(scanned(&predicate))), &params).await;
        let case = format!("{} IDs", listed.len());
        assert_eq!(outcome.result, expected, "{case}");
        assert_eq!(scan.result, expected, "{case}");
        assert_eq!(outcome.reads.1, 0, "{case}: scanned {outcome:?}");
        assert_eq!(outcome.reads.2, 0, "{case}: label bitmap {outcome:?}");
        if listed.len() > short {
            // The three indexed records, never the 200 listed IDs.
            assert!(outcome.reads.0 <= 2 * 3 + 8, "{case}: {outcome:?}");
        } else {
            assert!(outcome.reads.0 >= listed.len(), "{case}: {outcome:?}");
            assert!(outcome.reads.0 <= 2 * listed.len(), "{case}: {outcome:?}");
        }
    }
    db.close().await.unwrap();
}
