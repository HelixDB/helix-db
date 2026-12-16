//! A filter written after `dedup()`, `orderBy()` or `bind()` runs first and
//! reads the source index, so it must return exactly what the same filter
//! returns when written first, while filters after steps it cannot cross
//! keep their written meaning.

use db::{HelixDB, HelixDbSource};
use helix_ast::batch;
use helix_ast::expr::Predicate;
use helix_ast::graph::NodeRef;
use helix_ast::index::IndexSpec;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::traversal::{self, Order, Terminal, Traversal};
use helix_ast::value::{PropertyInput, PropertyValue};

/// Seeds seven `User` nodes (IDs in creation order) and activates equality
/// (`tenant`), unique (`email`) and ascending range (`seq`) indexes.
///
/// | node | tenant      | seq | email |
/// |------|-------------|-----|-------|
/// | 0    | "a"         | 3   | e0    |
/// | 1    | "b"         | 1   | e1    |
/// | 2    | "a"         | 3   | e2    |
/// | 3    | "a"         | 5   | e3    |
/// | 4    | null        | 2   | e4    |
/// | 5    | 1 (integer) | 4   | e5    |
/// | 6    | "1"         | 0   | e6    |
async fn seed_users(db: &HelixDB) {
    let user = |tenant: PropertyValue, seq: i64, email: &str| {
        traversal::g().add_n(
            "User",
            vec![
                ("tenant", PropertyInput::Value(tenant)),
                ("seq", PropertyInput::from(seq)),
                ("email", PropertyInput::from(email)),
            ],
        )
    };
    let rows = [
        (PropertyValue::from("a"), 3, "e0"),
        (PropertyValue::from("b"), 1, "e1"),
        (PropertyValue::from("a"), 3, "e2"),
        (PropertyValue::from("a"), 5, "e3"),
        (PropertyValue::Null, 2, "e4"),
        (PropertyValue::from(1_i64), 4, "e5"),
        (PropertyValue::from("1"), 0, "e6"),
    ];
    let write = rows.into_iter().enumerate().fold(
        batch::write_batch(),
        |write, (id, (tenant, seq, email))| {
            write.var_as(&format!("u{id}"), user(tenant, seq, email))
        },
    );
    db.query(QueryRequest::write(write.returning(Vec::<String>::new())))
        .await
        .expect("user fixture is committed");
    for spec in [
        IndexSpec::node_equality("User", "tenant"),
        IndexSpec::node_unique_equality("User", "email"),
        IndexSpec::node_range("User", "seq"),
    ] {
        let receipt = db
            .query(QueryRequest::write(
                batch::write_batch()
                    .var_as("operation", traversal::g().create_index_if_not_exists(spec))
                    .returning(["operation"]),
            ))
            .await
            .expect("user index is accepted");
        let Some(operation_id) = receipt["operation"]["operation_id"].as_str() else {
            panic!("accepted user index has an operation ID: {receipt}");
        };
        super::await_index_operation_success(db, operation_id, "user index").await;
    }
}

/// Runs `query` with the `ids` parameter set to `[2, 0, 2, 3, 0]`, which
/// repeats IDs (literal ID lists reject repeats).
async fn read(db: &HelixDB, query: Traversal<Terminal>) -> serde_json::Value {
    let ids = [2, 0, 2, 3, 0].map(QueryValue::I64).to_vec();
    let response = db
        .query(
            QueryRequest::read(batch::read_batch().var_as("r", query).returning(["r"]))
                .with_parameter_value("ids", QueryValue::Array(ids)),
        )
        .await
        .expect("read succeeds");
    response["r"].clone()
}

#[tokio::test]
async fn hoisted_filters_return_what_the_filter_first_form_returns() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "filter-hoisting-equivalence".to_owned(),
    })
    .await
    .expect("fixture opens");
    seed_users(&db).await;
    let users = || traversal::g().n_with_label("User");
    let predicates = [
        Predicate::eq("tenant", "a"),
        Predicate::eq("tenant", "1"),
        Predicate::eq("tenant", 1_i64),
        Predicate::is_null("tenant"),
        Predicate::eq("tenant", "missing"),
        Predicate::eq("email", "e2"),
        Predicate::and(vec![Predicate::eq("tenant", "a"), Predicate::gte("seq", 4)]),
    ];
    for predicate in predicates {
        let pairs = [
            (
                users().dedup().where_(predicate.clone()).id(),
                users().where_(predicate.clone()).dedup().id(),
            ),
            (
                users()
                    .order_by("seq", Order::Desc)
                    .where_(predicate.clone())
                    .limit(2_usize)
                    .values(vec!["seq"]),
                users()
                    .where_(predicate.clone())
                    .order_by("seq", Order::Desc)
                    .limit(2_usize)
                    .values(vec!["seq"]),
            ),
            (
                users()
                    .order_by("seq", Order::Asc)
                    .where_(predicate.clone())
                    .id(),
                users()
                    .where_(predicate.clone())
                    .order_by("seq", Order::Asc)
                    .id(),
            ),
            (
                users().bind("u").where_(predicate.clone()).count(),
                users().where_(predicate.clone()).count(),
            ),
            // Repeated parameter IDs keep their duplicates up to the dedup.
            (
                traversal::g()
                    .n(NodeRef::param("ids"))
                    .dedup()
                    .where_(predicate.clone())
                    .id(),
                traversal::g()
                    .n(NodeRef::param("ids"))
                    .where_(predicate.clone())
                    .dedup()
                    .id(),
            ),
        ];
        for (hoisted, written_first) in pairs {
            assert_eq!(
                read(&db, hoisted.clone()).await,
                read(&db, written_first).await,
                "{predicate:?}: {hoisted:?}"
            );
        }
    }

    assert_eq!(
        read(
            &db,
            users().dedup().where_(Predicate::eq("tenant", "a")).id()
        )
        .await,
        serde_json::json!([0, 2, 3])
    );
    assert_eq!(
        read(
            &db,
            users().dedup().where_(Predicate::eq("tenant", 1_i64)).id()
        )
        .await,
        serde_json::json!([5]),
        "an integer and its string spelling stay distinct keys"
    );
    assert_eq!(
        read(
            &db,
            users().dedup().where_(Predicate::is_null("tenant")).id()
        )
        .await,
        serde_json::json!([4])
    );
    assert_eq!(
        read(
            &db,
            users()
                .order_by("seq", Order::Desc)
                .where_(Predicate::eq("tenant", "a"))
                .values(vec!["seq"])
        )
        .await,
        serde_json::json!([{ "seq": 5 }, { "seq": 3 }, { "seq": 3 }])
    );
    db.close().await.expect("fixture closes");
}

#[tokio::test]
async fn filters_keep_their_meaning_after_steps_they_cannot_cross() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "filter-hoisting-boundaries".to_owned(),
    })
    .await
    .expect("fixture opens");
    seed_users(&db).await;
    let users = || traversal::g().n_with_label("User");
    let tenant = || Predicate::eq("tenant", "a");
    // A capture read later holds every row, not just the filtered ones.
    assert_eq!(
        read(
            &db,
            users().as_("all").where_(tenant()).select("all").count()
        )
        .await,
        serde_json::json!(7)
    );
    assert_eq!(
        read(
            &db,
            users().store("all").where_(tenant()).select("all").count()
        )
        .await,
        serde_json::json!(7)
    );
    // The top two by `seq` are nodes 3 and 5; only node 3 is tenant `a`.
    assert_eq!(
        read(
            &db,
            users()
                .order_by("seq", Order::Desc)
                .limit(2_usize)
                .where_(tenant())
                .id()
        )
        .await,
        serde_json::json!([3])
    );
    assert_eq!(
        read(&db, users().dedup().skip(5_usize).where_(tenant()).id()).await,
        serde_json::json!([])
    );
    db.close().await.expect("fixture closes");
}
