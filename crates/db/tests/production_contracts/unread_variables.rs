//! Removing an unread `as()`/`store()` and inlining a variable read only as
//! later sources must return exactly what the batch returned with them: the
//! same rows in the same order with the same repeats, the same counts and
//! the same results when the variable or the capture is read.

use db::{HelixDB, HelixDbSource};
use helix_ast::batch::{self, ReadBatch};
use helix_ast::expr::Predicate;
use helix_ast::graph::NodeRef;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::traversal::{self, Order};
use helix_ast::value::PropertyInput;

/// Seeds six `User` nodes (IDs 0-5) and `FOLLOWS` edges 0→1, 0→2, 1→2, 3→0,
/// 5→4. Users 0, 2 and 4 are `active`; `rank` ties at 2 for users 1 and 3.
async fn seed(db: &HelixDB) {
    let write = [
        (true, 5_i64),
        (false, 2),
        (true, 7),
        (false, 2),
        (true, 1),
        (false, 9),
    ]
    .into_iter()
    .enumerate()
    .fold(batch::write_batch(), |write, (id, (active, rank))| {
        write.var_as(
            &format!("u{id}"),
            traversal::g().add_n(
                "User",
                vec![
                    ("active", PropertyInput::from(active)),
                    ("rank", PropertyInput::from(rank)),
                ],
            ),
        )
    });
    let write = [(0_u64, 1_u64), (0, 2), (1, 2), (3, 0), (5, 4)]
        .into_iter()
        .enumerate()
        .fold(write, |write, (index, (from, to))| {
            write.var_as(
                &format!("e{index}"),
                traversal::g()
                    .n(from)
                    .add_e("FOLLOWS", to, Vec::<(&str, PropertyInput)>::new()),
            )
        });
    db.query(QueryRequest::write(write.returning(Vec::<String>::new())))
        .await
        .expect("graph fixture is committed");
}

async fn run(db: &HelixDB, batch: ReadBatch) -> serde_json::Value {
    let ids = [4, 1, 4, 0].map(QueryValue::I64).to_vec();
    db.query(QueryRequest::read(batch).with_parameter_value("ids", QueryValue::Array(ids)))
        .await
        .expect("read succeeds")
}

async fn open(database: &str) -> HelixDB {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: database.to_owned(),
    })
    .await
    .expect("fixture opens");
    seed(&db).await;
    db
}

#[tokio::test]
async fn unread_captures_return_what_the_traversal_without_them_returns() {
    let db = open("unread-captures").await;
    let users = || traversal::g().n_with_label("User");
    let active = || Predicate::eq("active", true);
    for (written, streaming) in [
        (
            users().as_("u").out(Some("FOLLOWS")).limit(10_usize).id(),
            users().out(Some("FOLLOWS")).limit(10_usize).id(),
        ),
        (
            users().as_("u").out(Some("FOLLOWS")).limit(2_usize).id(),
            users().out(Some("FOLLOWS")).limit(2_usize).id(),
        ),
        (
            users().where_(active()).store("seen").limit(0_usize).id(),
            users().where_(active()).limit(0_usize).id(),
        ),
        (
            users()
                .store("a")
                .as_("b")
                .order_by("rank", Order::Asc)
                .id(),
            users().order_by("rank", Order::Asc).id(),
        ),
        (
            traversal::g().n(NodeRef::param("ids")).as_("u").id(),
            traversal::g().n(NodeRef::param("ids")).id(),
        ),
        (
            traversal::g().n_with_label("Missing").as_("u").id(),
            traversal::g().n_with_label("Missing").id(),
        ),
    ] {
        let written = run(
            &db,
            batch::read_batch().var_as("r", written).returning(["r"]),
        )
        .await;
        let streaming = run(
            &db,
            batch::read_batch().var_as("r", streaming).returning(["r"]),
        )
        .await;
        assert_eq!(written, streaming);
    }
    // A read capture still holds every row it saw.
    assert_eq!(
        run(
            &db,
            batch::read_batch()
                .var_as(
                    "r",
                    users().as_("all").where_(active()).select("all").count()
                )
                .returning(["r"]),
        )
        .await,
        serde_json::json!({ "r": 6 })
    );
    assert_eq!(
        run(
            &db,
            batch::read_batch()
                .var_as(
                    "r",
                    users()
                        .where_(active())
                        .store("seen")
                        .limit(1_usize)
                        .count()
                )
                .var_as("s", traversal::g().n(NodeRef::var("seen")).count())
                .returning(["r", "s"]),
        )
        .await,
        serde_json::json!({ "r": 1, "s": 3 })
    );
    db.close().await.expect("fixture closes");
}

#[tokio::test]
async fn inlined_variables_return_what_the_variable_returned() {
    let db = open("inlined-variables").await;
    let users = || traversal::g().n_with_label("User");
    let var = |name: &str| traversal::g().n(NodeRef::var(name));
    assert_eq!(
        run(
            &db,
            batch::read_batch()
                .var_as("users", users())
                .var_as("total", var("users").count())
                .var_as("page", var("users").limit(2_usize).id())
                .returning(["total", "page"]),
        )
        .await,
        serde_json::json!({ "total": 6, "page": [0, 1] })
    );
    // Order, ties and repeats survive: the variable kept its stream order.
    assert_eq!(
        run(
            &db,
            batch::read_batch()
                .var_as("ranked", users().order_by("rank", Order::Desc))
                .var_as("r", var("ranked").limit(4_usize).id())
                .returning(["r"]),
        )
        .await,
        serde_json::json!({ "r": [5, 2, 0, 1] })
    );
    assert_eq!(
        run(
            &db,
            batch::read_batch()
                .var_as("picked", traversal::g().n(NodeRef::param("ids")))
                .var_as("r", var("picked").id())
                .returning(["r"]),
        )
        .await,
        run(
            &db,
            batch::read_batch()
                .var_as("r", traversal::g().n(NodeRef::param("ids")).id())
                .returning(["r"]),
        )
        .await,
        "parameter IDs keep their order and repeats"
    );
    // Chained variables and expansions.
    assert_eq!(
        run(
            &db,
            batch::read_batch()
                .var_as("active", users().where_(Predicate::eq("active", true)))
                .var_as("followed", var("active").out(Some("FOLLOWS")))
                .var_as("r", var("followed").dedup().id())
                .returning(["r"]),
        )
        .await,
        serde_json::json!({ "r": [1, 2] })
    );
    // Empty sources and zero limits.
    assert_eq!(
        run(
            &db,
            batch::read_batch()
                .var_as("none", traversal::g().n_with_label("Missing"))
                .var_as("total", var("none").count())
                .var_as("page", var("none").limit(0_usize).id())
                .returning(["total", "page"]),
        )
        .await,
        serde_json::json!({ "total": 0, "page": [] })
    );
    // A returned variable is still returned.
    assert_eq!(
        run(
            &db,
            batch::read_batch()
                .var_as("active", users().where_(Predicate::eq("active", true)).id())
                .var_as("r", users().count())
                .returning(["active", "r"]),
        )
        .await,
        serde_json::json!({ "active": [0, 2, 4], "r": 6 })
    );
    db.close().await.expect("fixture closes");
}

#[tokio::test]
async fn a_write_between_a_variable_and_its_reader_keeps_the_earlier_rows() {
    let db = open("variable-before-write").await;
    let response = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as("before", traversal::g().n_with_label("User"))
                .var_as(
                    "new",
                    traversal::g().add_n("User", vec![("rank", PropertyInput::from(0_i64))]),
                )
                .var_as("r", traversal::g().n(NodeRef::var("before")).count())
                .returning(["r"]),
        ))
        .await
        .expect("write succeeds");
    assert_eq!(response, serde_json::json!({ "r": 6 }));
    db.close().await.expect("fixture closes");
}

/// Nodes 0-2, all with `x = 1`; `L` edges 0→1, 1→0, 1→2.
async fn open_cycle(database: &str) -> HelixDB {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: database.to_owned(),
    })
    .await
    .expect("fixture opens");
    let write = (0..3).fold(batch::write_batch(), |write, id| {
        write.var_as(
            &format!("n{id}"),
            traversal::g().add_n("Node", vec![("x", PropertyInput::from(1_i64))]),
        )
    });
    let write = [(0_u64, 1_u64), (1, 0), (1, 2)]
        .into_iter()
        .enumerate()
        .fold(write, |write, (index, (from, to))| {
            write.var_as(
                &format!("e{index}"),
                traversal::g()
                    .n(from)
                    .add_e("L", to, Vec::<(&str, PropertyInput)>::new()),
            )
        });
    db.query(QueryRequest::write(write.returning(Vec::<String>::new())))
        .await
        .expect("graph fixture is committed");
    db
}

/// What `path()` gives a node row `n(var)` rebuilt: the node alone.
fn fresh_path(id: u64) -> serde_json::Value {
    serde_json::json!({ "bindings": {}, "current": { "node": id }, "path": [{ "node": id }] })
}

/// `n(var)`/`e(var)` rebuild rows with a fresh path, so a consumer that can
/// see path history must get what the materialized variable gives it, never
/// the hops of the traversal that wrote the variable.
#[tokio::test]
async fn inlining_never_leaks_the_definition_path_into_a_consumer() {
    let db = open_cycle("inlined-path-history").await;
    let two_hops = || traversal::g().n(0_u64).out(Some("L")).out(Some("L"));
    let out_edges = || traversal::g().n(1_u64).out_e(Some("L"));
    let nodes = || traversal::g().n(NodeRef::var("v"));
    let edges = || traversal::g().e(helix_ast::graph::EdgeRef::var("v"));
    let l = || Some("L");
    let fresh_paths = serde_json::json!([fresh_path(0), fresh_path(2)]);
    for ([inlinable, materialized], expected) in [
        (
            batches(two_hops(), nodes().simple_path().count()),
            serde_json::json!(2),
        ),
        (batches(two_hops(), nodes().path()), fresh_paths.clone()),
        (
            batches(out_edges(), edges().other_n().id()),
            serde_json::json!([1, 0, 1, 2]),
        ),
        (
            batches(
                two_hops(),
                nodes()
                    .repeat(
                        traversal::RepeatConfig::new(traversal::sub().out(l()).simple_path())
                            .times(1),
                    )
                    .count(),
            ),
            serde_json::json!(1),
        ),
        (
            batches(
                two_hops(),
                nodes().union(vec![
                    traversal::sub().path(),
                    traversal::sub().out(l()).simple_path(),
                ]),
            ),
            serde_json::json!([fresh_path(0), { "$id": 1 }, fresh_path(2)]),
        ),
        (
            batches(two_hops(), nodes().optional(traversal::sub().path())),
            fresh_paths.clone(),
        ),
        (
            batches(
                two_hops(),
                nodes().choose(
                    Predicate::eq("x", 1_i64),
                    traversal::sub().simple_path().path(),
                    None,
                ),
            ),
            fresh_paths.clone(),
        ),
        // History-blind consumers inline and still match.
        (
            batches(two_hops(), nodes().out(l()).id()),
            serde_json::json!([1]),
        ),
        (batches(two_hops(), nodes().count()), serde_json::json!(2)),
        (
            batches(out_edges(), edges().in_n().id()),
            serde_json::json!([1, 1]),
        ),
    ] {
        let label = format!("{:?}", inlinable.entries()[1]);
        let inlinable = run(&db, inlinable).await;
        let materialized = run(&db, materialized).await;
        assert_eq!(inlinable["r"], materialized["r"], "{label}");
        assert_eq!(inlinable["r"], expected, "{label}");
    }
    // On an edge `both` is `other_n`. The typed builder only offers it on
    // nodes, but the AST and the untyped SDKs accept it after `e(var)`.
    let both = |input: traversal::AstNode| traversal::AstNode::Both {
        input: Box::new(input),
        label: None,
    };
    let labelled_both = |input: traversal::AstNode| traversal::AstNode::Both {
        input: Box::new(input),
        label: Some("L".to_owned()),
    };
    let id = |input: traversal::AstNode| traversal::AstNode::Id {
        input: Box::new(input),
    };
    let read = |entries: Vec<(&str, traversal::AstNode)>, returns: &[&str]| {
        ReadBatch::try_from_parts(
            entries
                .into_iter()
                .map(|(name, root)| {
                    batch::BatchEntry::Query(Box::new(batch::NamedQuery {
                        name: Some(name.to_owned()),
                        root,
                        condition: None,
                    }))
                })
                .collect(),
            returns.iter().map(|name| (*name).to_owned()).collect(),
        )
        .expect("the batch is read-only")
    };
    let es = || traversal::g().e(helix_ast::graph::EdgeRef::var("es"));
    for (entries, expected) in [
        (
            vec![("r", id(both(es().into_ast())))],
            serde_json::json!([1, 0, 1, 2]),
        ),
        (
            vec![("r", id(labelled_both(es().into_ast())))],
            serde_json::json!([1, 0, 1, 2]),
        ),
        (
            vec![("r", id(both(es().has_label("L").into_ast())))],
            serde_json::json!([1, 0, 1, 2]),
        ),
        // `es` would inline into `v`, which reads the path.
        (
            vec![("v", both(es().into_ast())), ("r", nodes().id().into_ast())],
            serde_json::json!([1, 0, 1, 2]),
        ),
        // On the nodes an edge leads to, `both` reads no history and inlines.
        (
            vec![("r", id(both(es().out_n().into_ast())))],
            serde_json::json!([1, 1]),
        ),
    ] {
        let entries = std::iter::once(("es", out_edges().into_ast()))
            .chain(entries)
            .collect::<Vec<_>>();
        let label = format!("{:?}", entries.last());
        let names = entries.iter().map(|(name, _)| *name).collect::<Vec<_>>();
        let inlinable = run(&db, read(entries.clone(), &["r"])).await;
        let materialized = run(&db, read(entries, &names)).await;
        assert_eq!(inlinable["r"], materialized["r"], "{label}");
        assert_eq!(inlinable["r"], expected, "{label}");
    }
    db.close().await.expect("fixture closes");
}

/// `v = definition; r = consumer` returning `r`, which may inline `v`, and
/// the same batch also returning `v`, which keeps it materialized.
fn batches<D: traversal::TraversalState, C: traversal::TraversalState>(
    definition: traversal::Traversal<D>,
    consumer: traversal::Traversal<C>,
) -> [ReadBatch; 2] {
    let read = batch::read_batch()
        .var_as("v", definition)
        .var_as("r", consumer);
    [read.clone().returning(["r"]), read.returning(["r", "v"])]
}

/// `select` and `inject` hand on a variable's rows, path history and all, so
/// a consumer whose own name they read must hold the rows `n(v)`/`e(v)`
/// rebuilt, never the hops of the definition spliced below it.
#[tokio::test]
async fn a_consumer_read_with_its_history_never_sees_the_definition_path() {
    let db = open_cycle("inlined-consumer-history").await;
    let two_hops = || traversal::g().n(0_u64).out(Some("L")).out(Some("L"));
    let nodes = || traversal::g().n(NodeRef::var("v"));
    let fresh_paths = serde_json::json!([fresh_path(0), fresh_path(2)]);
    let read = |entries: Vec<(&str, traversal::AstNode)>, returns: &[&str]| {
        ReadBatch::try_from_parts(
            entries
                .into_iter()
                .map(|(name, root)| {
                    batch::BatchEntry::Query(Box::new(batch::NamedQuery {
                        name: Some(name.to_owned()),
                        root,
                        condition: None,
                    }))
                })
                .collect(),
            returns.iter().map(|name| (*name).to_owned()).collect(),
        )
        .expect("the batch is read-only")
    };
    let mut cases = Vec::new();
    for consumer in [nodes(), nodes().has_label("Node"), nodes().dedup()] {
        for (reader, expected) in [
            (
                traversal::g().inject("r").path().into_ast(),
                fresh_paths.clone(),
            ),
            (
                traversal::g().inject("r").simple_path().count().into_ast(),
                serde_json::json!(2),
            ),
            (
                traversal::g().n(0_u64).select("r").path().into_ast(),
                fresh_paths.clone(),
            ),
            (
                traversal::g().n(NodeRef::All).within("r").id().into_ast(),
                serde_json::json!([0, 2]),
            ),
        ] {
            cases.push((
                vec![
                    ("v", two_hops().into_ast()),
                    ("r", consumer.clone().into_ast()),
                    ("x", reader),
                ],
                expected,
            ));
        }
    }
    // Edges: `other_n` picks the endpoint the path did not arrive from, so a
    // fresh path gives both endpoints of each edge.
    cases.push((
        vec![
            ("v", traversal::g().n(1_u64).out_e(Some("L")).into_ast()),
            (
                "r",
                traversal::g()
                    .e(helix_ast::graph::EdgeRef::var("v"))
                    .into_ast(),
            ),
            (
                "x",
                traversal::AstNode::Id {
                    input: Box::new(traversal::AstNode::OtherN {
                        input: Box::new(traversal::AstNode::Inject {
                            input: None,
                            variable: "r".to_owned(),
                        }),
                    }),
                },
            ),
        ],
        serde_json::json!([1, 0, 1, 2]),
    ));
    // A source read of the consumer starts afresh, so `v` inlines into `r`
    // and `x` still sees fresh paths.
    cases.push((
        vec![
            ("v", two_hops().into_ast()),
            ("r", nodes().into_ast()),
            ("x", traversal::g().n(NodeRef::var("r")).path().into_ast()),
        ],
        fresh_paths.clone(),
    ));
    for (entries, expected) in cases {
        let label = format!("{:?}", &entries[1..]);
        // Returning `v` keeps it materialized.
        let inlinable = run(&db, read(entries.clone(), &["x"])).await;
        let materialized = run(&db, read(entries, &["x", "v"])).await;
        assert_eq!(inlinable["x"], materialized["x"], "{label}");
        assert_eq!(inlinable["x"], expected, "{label}");
    }
    db.close().await.expect("fixture closes");
}
