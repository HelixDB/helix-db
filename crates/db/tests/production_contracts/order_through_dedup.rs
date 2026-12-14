//! A descending order before or after `dedup()` over a range-indexed source
//! reads the index in reverse, so it must return exactly what the same order
//! returns without the dedup: the same rows, ties in the same order, nodes
//! without the property kept or dropped the same way, and limits counted the
//! same.

use db::{HelixDB, HelixDbSource};
use helix_ast::batch;
use helix_ast::expr::Predicate;
use helix_ast::index::IndexSpec;
use helix_ast::query::QueryRequest;
use helix_ast::traversal::{self, OnNodes, Order, ReadOnly, Terminal, Traversal};
use helix_ast::value::{PropertyInput, PropertyValue};

/// Seeds eight `Message` nodes (IDs in creation order) and activates an
/// ascending range index on `createdAt` and an equality index on `tenant`.
/// A range index rejects null values, so two nodes leave `createdAt` unset.
///
/// | node | tenant | createdAt |
/// |------|--------|-----------|
/// | 0    | a      | 5         |
/// | 1    | b      | 3         |
/// | 2    | a      | 3         |
/// | 3    | b      | (missing) |
/// | 4    | a      | 8         |
/// | 5    | b      | (missing) |
/// | 6    | a      | 1         |
/// | 7    | b      | 8         |
async fn seed_messages(db: &HelixDB) {
    let created_at = [
        Some(PropertyValue::from(5_i64)),
        Some(PropertyValue::from(3_i64)),
        Some(PropertyValue::from(3_i64)),
        None,
        Some(PropertyValue::from(8_i64)),
        None,
        Some(PropertyValue::from(1_i64)),
        Some(PropertyValue::from(8_i64)),
    ];
    let write =
        created_at
            .into_iter()
            .enumerate()
            .fold(batch::write_batch(), |write, (id, created_at)| {
                let tenant = if id % 2 == 0 { "a" } else { "b" };
                let properties = std::iter::once(("tenant", PropertyInput::from(tenant)))
                    .chain(created_at.map(|value| ("createdAt", PropertyInput::Value(value))))
                    .collect::<Vec<_>>();
                write.var_as(
                    &format!("m{id}"),
                    traversal::g().add_n("Message", properties),
                )
            });
    db.query(QueryRequest::write(write.returning(Vec::<String>::new())))
        .await
        .expect("message fixture is committed");
    for spec in [
        IndexSpec::node_range("Message", "createdAt"),
        IndexSpec::node_equality("Message", "tenant"),
    ] {
        let receipt = db
            .query(QueryRequest::write(
                batch::write_batch()
                    .var_as("operation", traversal::g().create_index_if_not_exists(spec))
                    .returning(["operation"]),
            ))
            .await
            .expect("message index is accepted");
        let Some(operation_id) = receipt["operation"]["operation_id"].as_str() else {
            panic!("accepted message index has an operation ID: {receipt}");
        };
        super::await_index_operation_success(db, operation_id, "message index").await;
    }
}

async fn read(db: &HelixDB, query: Traversal<Terminal>) -> serde_json::Value {
    let response = db
        .query(QueryRequest::read(
            batch::read_batch().var_as("r", query).returning(["r"]),
        ))
        .await
        .expect("read succeeds");
    response["r"].clone()
}

async fn open(database: &str) -> HelixDB {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: database.to_owned(),
    })
    .await
    .expect("fixture opens");
    seed_messages(&db).await;
    db
}

#[tokio::test]
async fn ordering_through_dedup_returns_what_the_plain_order_returns() {
    let db = open("order-through-dedup-equivalence").await;
    let sources: [fn() -> Traversal<OnNodes, ReadOnly>; 3] = [
        || traversal::g().n_with_label_where("Message", Predicate::gte("createdAt", 0)),
        || {
            traversal::g().n_with_label_where(
                "Message",
                Predicate::and(vec![
                    Predicate::eq("tenant", "a"),
                    Predicate::gte("createdAt", 0),
                ]),
            )
        },
        || traversal::g().n_with_label("Message"),
    ];
    for source in sources {
        for order in [Order::Desc, Order::Asc] {
            for limit in [0_usize, 1, 2, 3, 100] {
                let plain =
                    read(&db, source().order_by("createdAt", order).limit(limit).id()).await;
                for through in [
                    source().dedup().order_by("createdAt", order).limit(limit),
                    source().order_by("createdAt", order).dedup().limit(limit),
                    source()
                        .dedup()
                        .dedup()
                        .order_by("createdAt", order)
                        .dedup()
                        .limit(limit),
                ] {
                    assert_eq!(
                        read(&db, through.id()).await,
                        plain,
                        "{order:?} limit {limit}"
                    );
                }
            }
        }
    }
    db.close().await.expect("fixture closes");
}

#[tokio::test]
async fn ordering_through_dedup_keeps_ties_limits_and_missing_values() {
    let db = open("order-through-dedup-literals").await;
    let created = || traversal::g().n_with_label_where("Message", Predicate::gte("createdAt", 0));
    assert_eq!(
        read(
            &db,
            created()
                .dedup()
                .order_by("createdAt", Order::Desc)
                .limit(100_usize)
                .values(vec!["createdAt"])
        )
        .await,
        serde_json::json!([8, 8, 5, 3, 3, 1].map(|at| serde_json::json!({ "createdAt": at }))),
        "only nodes in the range are read, highest first"
    );
    assert_eq!(
        read(
            &db,
            created()
                .dedup()
                .order_by("createdAt", Order::Desc)
                .limit(2_usize)
                .values(vec!["createdAt"])
        )
        .await,
        serde_json::json!([{ "createdAt": 8 }, { "createdAt": 8 }]),
        "a limit inside a tie keeps exactly the limit"
    );
    assert_eq!(
        read(
            &db,
            created()
                .dedup()
                .order_by("createdAt", Order::Asc)
                .limit(3_usize)
                .values(vec!["createdAt"])
        )
        .await,
        serde_json::json!([{ "createdAt": 1 }, { "createdAt": 3 }, { "createdAt": 3 }])
    );
    assert_eq!(
        read(
            &db,
            created()
                .dedup()
                .order_by("createdAt", Order::Desc)
                .limit(0_usize)
                .id()
        )
        .await,
        serde_json::json!([])
    );
    assert_eq!(
        read(
            &db,
            traversal::g()
                .n_with_label("Message")
                .dedup()
                .order_by("createdAt", Order::Desc)
                .limit(100_usize)
                .count()
        )
        .await,
        serde_json::json!(8),
        "ordering the whole label keeps nodes without the property"
    );
    assert_eq!(
        read(
            &db,
            traversal::g()
                .n_with_label_where("Message", Predicate::gte("createdAt", 100))
                .dedup()
                .order_by("createdAt", Order::Desc)
                .limit(5_usize)
                .id()
        )
        .await,
        serde_json::json!([]),
        "an empty range stays empty"
    );
    db.close().await.expect("fixture closes");
}
