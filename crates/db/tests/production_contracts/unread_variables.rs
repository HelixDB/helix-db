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
