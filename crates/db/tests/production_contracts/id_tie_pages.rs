//! `[p, $id]` pagination contracts reached through public requests.
//!
//! A range index serves `orderByMultiple([p, $id asc])` without a sort, and
//! the planner sorts every other tie order. Each request below is compared
//! with the order a full sort defines, so a page served by either path must
//! match it exactly, across tie groups larger than a page and both physical
//! index directions.

use std::cmp::Ordering;

use db::{HelixDB, HelixDbSource};
use helix_ast::batch;
use helix_ast::expr::Predicate;
use helix_ast::graph::NodeRef;
use helix_ast::index::IndexSpec;
use helix_ast::query::QueryRequest;
use helix_ast::traversal::{self, Order, Terminal, Traversal};
use helix_ast::value::PropertyInput;

const NODES: usize = 36;
const EDGES: usize = 30;
const PAGE: usize = 3;

/// A window over an ordered stream.
#[derive(Debug, Clone, Copy)]
enum Window {
    All,
    Limit(usize),
    Skip(usize),
    SkipLimit(usize, usize),
    Range(usize, usize),
}

impl Window {
    fn slice(self, rows: &[u64]) -> &[u64] {
        let clamp = |index: usize| index.min(rows.len());
        match self {
            Self::All => rows,
            Self::Limit(count) => &rows[..clamp(count)],
            Self::Skip(skip) => &rows[clamp(skip)..],
            Self::SkipLimit(skip, count) => &rows[clamp(skip)..clamp(skip + count)],
            Self::Range(start, end) => &rows[clamp(start)..clamp(end)],
        }
    }
}

/// Node `i` has `score = (7i) % 4` unless `i % 9 == 0` (missing); edge `i`
/// links node `i` to node `i + 1` with `weight = (5i) % 3` unless `i % 7 == 0`
/// (missing). Every value repeats across interleaved IDs, so each tie group
/// spans several pages.
async fn seed(db: &HelixDB) {
    let mut write = batch::write_batch();
    for node in 0..NODES {
        let mut properties = vec![("name", PropertyInput::from(format!("item-{node}")))];
        if node % 9 != 0 {
            properties.push(("score", PropertyInput::from(((node * 7) % 4) as i64)));
        }
        write = write.var_as(
            &format!("n{node}"),
            traversal::g().add_n("Item", properties),
        );
    }
    for edge in 0..EDGES {
        let properties = if edge % 7 == 0 {
            Vec::new()
        } else {
            vec![("weight", PropertyInput::from(((edge * 5) % 3) as i64))]
        };
        write = write.var_as(
            &format!("e{edge}"),
            traversal::g().n(NodeRef::var(format!("n{edge}"))).add_e(
                "LINK",
                NodeRef::var(format!("n{}", edge + 1)),
                properties,
            ),
        );
    }
    db.query(QueryRequest::write(write.returning(Vec::<String>::new())))
        .await
        .expect("tie fixture is committed");
    // Ascending node rows and descending edge rows cover both physical lanes.
    for spec in [
        IndexSpec::node_range("Item", "score"),
        IndexSpec::edge_range_desc("LINK", "weight"),
    ] {
        let receipt = db
            .query(QueryRequest::write(
                batch::write_batch()
                    .var_as("operation", traversal::g().create_index_if_not_exists(spec))
                    .returning(["operation"]),
            ))
            .await
            .expect("tie index is accepted");
        let Some(operation_id) = receipt["operation"]["operation_id"].as_str() else {
            panic!("accepted tie index has an operation ID: {receipt}");
        };
        super::await_index_operation_success(db, operation_id, "tie index").await;
    }
}

/// Reads `(id, property)` for every element, as stored.
async fn stored_values(db: &HelixDB, edges: bool, property: &str) -> Vec<(u64, Option<i64>)> {
    let read = if edges {
        traversal::g()
            .e_with_label("LINK")
            .value_map(Some(vec!["$id", property]))
    } else {
        traversal::g()
            .n_with_label("Item")
            .value_map(Some(vec!["$id", property]))
    };
    let response = db
        .query(QueryRequest::read(
            batch::read_batch().var_as("rows", read).returning(["rows"]),
        ))
        .await
        .expect("stored values are readable");
    response["rows"]
        .as_array()
        .expect("value maps are an array")
        .iter()
        .map(|row| {
            (
                row["$id"].as_u64().expect("every element has an ID"),
                row.get(property).and_then(serde_json::Value::as_i64),
            )
        })
        .collect()
}

/// The order a full sort defines: missing values sort before present ones
/// ascending (after them descending), and IDs order equal values.
fn sorted(rows: &[(u64, Option<i64>)], filtered: bool, value: Order, id: Order) -> Vec<u64> {
    let direct = |ordering: Ordering, order: Order| match order {
        Order::Asc => ordering,
        Order::Desc => ordering.reverse(),
    };
    let mut rows = rows
        .iter()
        .filter(|(_, property)| !filtered || property.is_some())
        .copied()
        .collect::<Vec<_>>();
    rows.sort_by(|(left_id, left), (right_id, right)| {
        direct(left.cmp(right), value).then_with(|| direct(left_id.cmp(right_id), id))
    });
    rows.into_iter().map(|(id, _)| id).collect()
}

fn ordered(
    edges: bool,
    filtered: bool,
    property: &str,
    keys: Vec<(&str, Order)>,
    window: Window,
) -> Traversal<Terminal> {
    // Node and edge streams are distinct builder types; each arm applies the
    // same window.
    if edges {
        let source = if filtered {
            traversal::g().e_with_label_where("LINK", Predicate::gte(property, 0_i64))
        } else {
            traversal::g().e_with_label("LINK")
        };
        let source = source.order_by_multiple(keys);
        match window {
            Window::All => source.id(),
            Window::Limit(count) => source.limit(count).id(),
            Window::Skip(skip) => source.skip(skip).id(),
            Window::SkipLimit(skip, count) => source.skip(skip).limit(count).id(),
            Window::Range(start, end) => source.range(start, end).id(),
        }
    } else {
        let source = if filtered {
            traversal::g().n_with_label_where("Item", Predicate::gte(property, 0_i64))
        } else {
            traversal::g().n_with_label("Item")
        };
        let source = source.order_by_multiple(keys);
        match window {
            Window::All => source.id(),
            Window::Limit(count) => source.limit(count).id(),
            Window::Skip(skip) => source.skip(skip).id(),
            Window::SkipLimit(skip, count) => source.skip(skip).limit(count).id(),
            Window::Range(start, end) => source.range(start, end).id(),
        }
    }
}

/// Every window of every `[p, $id]` order, served by an index or by a sort,
/// returns exactly the slice of the fully sorted stream, and consecutive pages
/// smaller than a tie group concatenate to it without gaps or repeats.
#[tokio::test]
async fn value_then_id_pages_match_the_sorted_order() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "id-tie-pages".to_owned(),
    })
    .await
    .expect("tie fixture opens");
    seed(&db).await;
    for (edges, property) in [(false, "score"), (true, "weight")] {
        let stored = stored_values(&db, edges, property).await;
        assert_eq!(stored.len(), if edges { EDGES } else { NODES });
        for filtered in [true, false] {
            for value in [Order::Asc, Order::Desc] {
                for id in [Order::Asc, Order::Desc] {
                    let expected = sorted(&stored, filtered, value, id);
                    let pages = expected.len() / PAGE + 1;
                    let mut windows = vec![
                        Window::All,
                        Window::Limit(0),
                        Window::Limit(1),
                        Window::Limit(PAGE + 2),
                        Window::Skip(PAGE + 1),
                        Window::SkipLimit(2, 5),
                        Window::SkipLimit(expected.len(), 4),
                        Window::Range(expected.len() - 2, expected.len() + 5),
                    ];
                    windows.extend(
                        (0..pages).map(|page| Window::Range(page * PAGE, (page + 1) * PAGE)),
                    );
                    let read = windows.iter().enumerate().fold(
                        batch::read_batch(),
                        |read, (index, window)| {
                            read.var_as(
                                &format!("w{index}"),
                                ordered(
                                    edges,
                                    filtered,
                                    property,
                                    vec![(property, value), ("$id", id)],
                                    *window,
                                ),
                            )
                        },
                    );
                    let names = (0..windows.len())
                        .map(|index| format!("w{index}"))
                        .collect::<Vec<_>>();
                    let response = db
                        .query(QueryRequest::read(read.returning(names)))
                        .await
                        .expect("ordered windows are readable");
                    let context = format!(
                        "edges={edges} filtered={filtered} {property} {value:?} $id {id:?}"
                    );
                    let results = windows
                        .iter()
                        .enumerate()
                        .map(|(index, window)| {
                            let rows: Vec<u64> =
                                serde_json::from_value(response[format!("w{index}")].clone())
                                    .expect("ordered windows return IDs");
                            assert_eq!(rows, window.slice(&expected), "{context} {window:?}");
                            rows
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(
                        results[windows.len() - pages..].concat(),
                        expected,
                        "{context}: consecutive pages concatenate to the order"
                    );
                }
            }
        }
    }
    db.close().await.expect("tie fixture closes");
}
