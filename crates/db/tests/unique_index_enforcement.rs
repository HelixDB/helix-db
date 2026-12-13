//! A node unique equality index admits at most one live node per value on
//! every write path. Each check reads the authoritative node rows through a
//! label scan, so a broken index cannot hide a duplicate.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use db::config;
use db::error::{ElementKind, HelixDbError};
use db::{HelixDB, HelixDbSource};
use helix_ast::expr::Predicate;
use helix_ast::graph::NodeRef;
use helix_ast::index::IndexSpec;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::value::PropertyInput;
use helix_ast::{batch, traversal};

const LABEL: &str = "User";

async fn open(source: HelixDbSource) -> Arc<HelixDB> {
    Arc::new(HelixDB::open(source).await.unwrap())
}

fn memory(name: &str) -> HelixDbSource {
    HelixDbSource::InMemory {
        database: name.to_owned(),
    }
}

/// Starts the unique `User.<property>` index build and returns its
/// operation ID.
async fn create_unique_index(db: &HelixDB, property: &str) -> String {
    let receipt = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "operation",
                    traversal::g().create_index_if_not_exists(IndexSpec::node_unique_equality(
                        LABEL, property,
                    )),
                )
                .returning(["operation"]),
        ))
        .await
        .unwrap();
    receipt["operation"]["operation_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// Waits for an index operation to finish and returns its terminal status.
async fn finished(db: &HelixDB, operation_id: &str) -> String {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let status = db
                .query(QueryRequest::read(
                    batch::read_batch()
                        .var_as("status", traversal::g().get_index_operation(operation_id))
                        .returning(["status"]),
                ))
                .await
                .unwrap();
            match status["status"]["status"].as_str() {
                Some("queued" | "running") => tokio::time::sleep(Duration::from_millis(5)).await,
                Some(state) => break state.to_owned(),
                None => panic!("index operation status: {status}"),
            }
        }
    })
    .await
    .expect("index operation finishes")
}

async fn unique_db(name: &str) -> Arc<HelixDB> {
    let db = open(memory(name)).await;
    let operation = create_unique_index(&db, "email").await;
    assert_eq!(finished(&db, &operation).await, "succeeded");
    db
}

async fn add(db: &HelixDB, email: &str) -> Result<u64, HelixDbError> {
    let created = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "user",
                    traversal::g().add_n(LABEL, vec![("email", PropertyInput::from(email))]),
                )
                .returning(["user"]),
        ))
        .await?;
    Ok(created["user"][0]["$id"].as_u64().unwrap())
}

async fn set_email(db: &HelixDB, id: u64, email: &str) -> Result<(), HelixDbError> {
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as(
                "updated",
                traversal::g()
                    .n(NodeRef::id(id))
                    .set_property("email", email),
            )
            .returning(Vec::<String>::new()),
    ))
    .await
    .map(drop)
}

/// Live node IDs per value of `property`, read from the node rows of a
/// label scan.
async fn owners_of(db: &HelixDB, property: &str) -> BTreeMap<String, Vec<u64>> {
    let rows = db
        .query(QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "rows",
                    traversal::g()
                        .n_with_label(LABEL)
                        .value_map(Some(vec!["$id", property])),
                )
                .returning(["rows"]),
        ))
        .await
        .unwrap();
    rows["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| Some((row[property].as_str()?, row["$id"].as_u64()?)))
        .fold(BTreeMap::new(), |mut owners, (value, id)| {
            owners
                .entry(value.to_owned())
                .or_insert_with(Vec::new)
                .push(id);
            owners
        })
}

/// Live node count per email, read from the node rows of a label scan.
async fn emails(db: &HelixDB) -> BTreeMap<String, usize> {
    owners_of(db, "email")
        .await
        .into_iter()
        .map(|(email, ids)| (email, ids.len()))
        .collect()
}

fn assert_unique(counts: &BTreeMap<String, usize>) {
    let duplicated = counts
        .iter()
        .filter(|(_, count)| **count > 1)
        .collect::<Vec<_>>();
    assert!(
        duplicated.is_empty(),
        "duplicate live values: {duplicated:?}"
    );
}

fn assert_violation(result: Result<impl std::fmt::Debug, HelixDbError>) {
    assert!(
        matches!(result, Err(HelixDbError::UniqueConstraintViolation { .. })),
        "{result:?}"
    );
}

#[tokio::test]
async fn separate_requests_reject_a_taken_value() {
    let db = unique_db("unique-separate").await;
    add(&db, "a@x").await.unwrap();
    assert_violation(add(&db, "a@x").await);
    assert_unique(&emails(&db).await);
}

#[tokio::test]
async fn one_batch_rejects_two_claims_of_one_value() {
    let db = unique_db("unique-same-batch").await;
    let add = || traversal::g().add_n(LABEL, vec![("email", PropertyInput::from("a@x"))]);
    assert_violation(
        db.query(QueryRequest::write(
            batch::write_batch()
                .var_as("first", add())
                .var_as("second", add())
                .returning(Vec::<String>::new()),
        ))
        .await,
    );
    assert!(emails(&db).await.is_empty());
}

#[tokio::test]
async fn for_each_rejects_duplicate_items() {
    let db = unique_db("unique-for-each").await;
    let item = |email: &str| {
        QueryValue::Object(BTreeMap::from([(
            "email".to_owned(),
            QueryValue::String(email.to_owned()),
        )]))
    };
    assert_violation(
        db.query(
            QueryRequest::write(
                batch::write_batch()
                    .for_each_param(
                        "items",
                        batch::write_batch().var_as(
                            "user",
                            traversal::g()
                                .add_n(LABEL, vec![("email", PropertyInput::param("email"))]),
                        ),
                    )
                    .returning(Vec::<String>::new()),
            )
            .with_parameter_value(
                "items",
                QueryValue::Array(vec![item("a@x"), item("b@x"), item("a@x")]),
            ),
        )
        .await,
    );
    assert!(emails(&db).await.is_empty());
}

#[tokio::test]
async fn set_property_rejects_a_taken_value_and_allows_its_own() {
    let db = unique_db("unique-set-property").await;
    let first = add(&db, "a@x").await.unwrap();
    let second = add(&db, "b@x").await.unwrap();
    assert_violation(set_email(&db, second, "a@x").await);
    set_email(&db, first, "a@x").await.unwrap();
    set_email(&db, first, "c@x").await.unwrap();
    set_email(&db, second, "a@x").await.unwrap();
    assert_eq!(
        emails(&db).await,
        BTreeMap::from([("a@x".to_owned(), 1), ("c@x".to_owned(), 1)])
    );
}

#[tokio::test]
async fn released_values_can_be_claimed_again() {
    let db = unique_db("unique-release").await;
    let first = add(&db, "a@x").await.unwrap();
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as("gone", traversal::g().n(NodeRef::id(first)).drop())
            .returning(Vec::<String>::new()),
    ))
    .await
    .unwrap();
    let second = add(&db, "a@x").await.unwrap();
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as(
                "cleared",
                traversal::g()
                    .n(NodeRef::id(second))
                    .remove_property("email"),
            )
            .returning(Vec::<String>::new()),
    ))
    .await
    .unwrap();
    add(&db, "a@x").await.unwrap();
    assert_eq!(emails(&db).await, BTreeMap::from([("a@x".to_owned(), 1)]));
}

#[tokio::test]
async fn drop_and_reclaim_in_one_batch() {
    let db = unique_db("unique-drop-reclaim").await;
    let first = add(&db, "a@x").await.unwrap();
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as("gone", traversal::g().n(NodeRef::id(first)).drop())
            .var_as(
                "user",
                traversal::g().add_n(LABEL, vec![("email", PropertyInput::from("a@x"))]),
            )
            .returning(Vec::<String>::new()),
    ))
    .await
    .unwrap();
    assert_eq!(emails(&db).await, BTreeMap::from([("a@x".to_owned(), 1)]));
}

/// Opens a store whose index builds advance only when the test steps them.
async fn stepped(name: &str) -> Arc<HelixDB> {
    Arc::new(
        HelixDB::open_with_config(
            memory(name),
            config::DbConfig::new().with_secondary_index_lifecycle_tuning(
                config::SecondaryIndexLifecycleTuning::default()
                    .with_worker_mode(config::SecondaryIndexLifecycleWorkerMode::Disabled),
            ),
        )
        .await
        .unwrap(),
    )
}

/// Where a test's writes meet the unique index: once it is Active, or while
/// it builds, after its scan claimed every seeded value.
#[derive(Debug, Clone, Copy)]
enum IndexState {
    Active,
    Building,
}

/// Seeds one user per email on a stepped store, then steps its unique index
/// to `state`. Returns the store, the index operation and the seeded IDs.
async fn seeded(
    name: &str,
    state: IndexState,
    emails: &[&str],
) -> (Arc<HelixDB>, String, Vec<u64>) {
    let db = stepped(&format!("{name}-{state:?}")).await;
    let mut ids = Vec::with_capacity(emails.len());
    for email in emails {
        ids.push(add(&db, email).await.unwrap());
    }
    let operation = create_unique_index(&db, "email").await;
    match state {
        IndexState::Active => assert_eq!(step_to_end(&db, &operation).await, "succeeded"),
        IndexState::Building => loop {
            let status = db
                .query(QueryRequest::read(
                    batch::read_batch()
                        .var_as("status", traversal::g().get_index_operation(&operation))
                        .returning(["status"]),
                ))
                .await
                .unwrap();
            if status["status"]["stage"] == "catch_up" {
                break;
            }
            assert!(
                db.process_secondary_index_lifecycle_once().await.unwrap(),
                "the build stopped before its scan finished: {status}"
            );
        },
    }
    (db, operation, ids)
}

/// Steps a stepped store's index operation until no work remains and
/// returns its terminal status.
async fn step_to_end(db: &HelixDB, operation_id: &str) -> String {
    while db.process_secondary_index_lifecycle_once().await.unwrap() {}
    finished(db, operation_id).await
}

/// A request is judged by the values it leaves: one that hands a value from
/// one node to another commits whichever it writes first, while the index is
/// Active or building, and only two live nodes with one value fail it.
#[tokio::test]
async fn one_batch_commits_its_final_state_in_any_order() {
    for state in [IndexState::Active, IndexState::Building] {
        let (db, operation, ids) = seeded(
            "unique-final-state",
            state,
            &[
                "add-drop@x",
                "move@x",
                "swap-1@x",
                "swap-2@x",
                "drop-add@x",
                "released@x",
            ],
        )
        .await;
        let [add_drop, moved, swap_1, swap_2, drop_add, released] = ids[..] else {
            unreachable!("six users were seeded")
        };
        let user =
            |email: &str| traversal::g().add_n(LABEL, vec![("email", PropertyInput::from(email))]);
        let set = |id: u64, email: &str| {
            traversal::g()
                .n(NodeRef::id(id))
                .set_property("email", email)
        };
        let delete = |id: u64| traversal::g().n(NodeRef::id(id)).drop();
        let run = |writes: batch::WriteBatch, returned: &'static [&'static str]| {
            db.query(QueryRequest::write(
                writes.returning(returned.iter().copied()),
            ))
        };
        let mut added = BTreeMap::new();
        for (email, writes) in [
            (
                "add-drop@x",
                batch::write_batch()
                    .var_as("user", user("add-drop@x"))
                    .var_as("gone", delete(add_drop)),
            ),
            (
                "move@x",
                batch::write_batch()
                    .var_as("user", user("move@x"))
                    .var_as("moved", set(moved, "moved@x")),
            ),
            (
                "drop-add@x",
                batch::write_batch()
                    .var_as("gone", delete(drop_add))
                    .var_as("user", user("drop-add@x")),
            ),
        ] {
            let created = run(writes, &["user"])
                .await
                .unwrap_or_else(|error| panic!("{state:?}: {email}: {error}"));
            added.insert(email, created["user"][0]["$id"].as_u64().unwrap());
        }
        run(
            batch::write_batch()
                .var_as("first", set(swap_1, "swap-2@x"))
                .var_as("second", set(swap_2, "swap-1@x")),
            &[],
        )
        .await
        .unwrap_or_else(|error| panic!("{state:?}: swap: {error}"));
        for writes in [
            batch::write_batch()
                .var_as("first", user("dup@x"))
                .var_as("second", user("dup@x")),
            batch::write_batch()
                .var_as("gone", delete(released))
                .var_as("first", user("released@x"))
                .var_as("second", user("released@x")),
        ] {
            assert_violation(run(writes, &[]).await);
        }

        let expected = BTreeMap::from([
            ("add-drop@x".to_owned(), vec![added["add-drop@x"]]),
            ("drop-add@x".to_owned(), vec![added["drop-add@x"]]),
            ("move@x".to_owned(), vec![added["move@x"]]),
            ("moved@x".to_owned(), vec![moved]),
            ("released@x".to_owned(), vec![released]),
            ("swap-1@x".to_owned(), vec![swap_2]),
            ("swap-2@x".to_owned(), vec![swap_1]),
        ]);
        assert_eq!(owners_of(&db, "email").await, expected, "{state:?}");
        if matches!(state, IndexState::Building) {
            assert_eq!(step_to_end(&db, &operation).await, "succeeded");
            assert_eq!(owners_of(&db, "email").await, expected);
        }
        for (email, owner) in &expected {
            let duplicate = add(&db, email).await;
            assert!(
                matches!(
                    duplicate,
                    Err(HelixDbError::UniqueConstraintViolation {
                        element: ElementKind::Node,
                        existing_id,
                        ..
                    }) if vec![existing_id] == *owner
                ),
                "{state:?}: {email} lost its claim: {duplicate:?}"
            );
        }
    }
}

/// Cypher statements that hand a value between nodes commit, while the index
/// is Active or building: a CREATE before the DELETE that frees its value,
/// and one SET that swaps two values.
#[tokio::test]
async fn cypher_statements_commit_their_final_state_in_any_order() {
    for state in [IndexState::Active, IndexState::Building] {
        let (db, operation, ids) = seeded(
            "unique-cypher-final-state",
            state,
            &["cy-old@x", "cy-1@x", "cy-2@x", "cy-taken@x"],
        )
        .await;
        let [old, first, second, taken] = ids[..] else {
            unreachable!("four users were seeded")
        };
        for statement in [
            "MATCH (old:User {email: 'cy-old@x'}) CREATE (:User {email: 'cy-old@x'}) DELETE old",
            "MATCH (x:User {email: 'cy-1@x'}), (y:User {email: 'cy-2@x'}) \
             SET x.email = 'cy-2@x', y.email = 'cy-1@x'",
        ] {
            cypher(&db, statement)
                .await
                .unwrap_or_else(|error| panic!("{state:?}: {statement}: {error}"));
        }
        for statement in [
            "CREATE (:User {email: 'cy-dup@x'}), (:User {email: 'cy-dup@x'})",
            "MATCH (old:User {email: 'cy-taken@x'}) CREATE (:User {email: 'cy-taken@x'})",
        ] {
            let result = cypher(&db, statement).await;
            assert!(
                matches!(
                    result,
                    Err(db::cypher::Error::Storage(
                        HelixDbError::UniqueConstraintViolation { .. }
                    ))
                ),
                "{state:?}: {statement}: {result:?}"
            );
        }
        let owners = owners_of(&db, "email").await;
        assert_eq!(
            owners.keys().map(String::as_str).collect::<Vec<_>>(),
            vec!["cy-1@x", "cy-2@x", "cy-old@x", "cy-taken@x"],
            "{state:?}"
        );
        assert_eq!(owners["cy-old@x"].len(), 1, "{state:?}");
        assert_ne!(owners["cy-old@x"], vec![old], "{state:?}");
        assert_eq!(owners["cy-1@x"], vec![second], "{state:?}");
        assert_eq!(owners["cy-2@x"], vec![first], "{state:?}");
        assert_eq!(owners["cy-taken@x"], vec![taken], "{state:?}");
        if matches!(state, IndexState::Building) {
            assert_eq!(step_to_end(&db, &operation).await, "succeeded");
            assert_eq!(owners_of(&db, "email").await, owners);
        }
    }
}

/// Asserts `result` is a unique violation of `User.<property>` naming
/// `existing` as the value's owner.
fn assert_violation_of(
    result: Result<impl std::fmt::Debug, HelixDbError>,
    property: &str,
    existing: u64,
) {
    assert!(
        matches!(
            &result,
            Err(HelixDbError::UniqueConstraintViolation {
                element: ElementKind::Node,
                label,
                property: violated,
                existing_id,
                ..
            }) if label == LABEL && violated == property && *existing_id == existing
        ),
        "{property}: {result:?}"
    );
}

/// One request that changes two unique properties of the label is judged
/// by each property's final values: releases on either index land before
/// claims on both. A node may take one user's email and another's handle
/// before they move off, two users may swap both, and a duplicate handle
/// fails the request even though its email is free, writing nothing.
#[tokio::test]
async fn one_batch_judges_two_unique_properties_by_their_final_state() {
    let db = unique_db("unique-two-properties").await;
    let operation = create_unique_index(&db, "handle").await;
    assert_eq!(finished(&db, &operation).await, "succeeded");
    let user = |email: &str, handle: &str| {
        traversal::g().add_n(
            LABEL,
            vec![
                ("email", PropertyInput::from(email)),
                ("handle", PropertyInput::from(handle)),
            ],
        )
    };
    let set = |id: u64, property: &str, value: &str| {
        traversal::g()
            .n(NodeRef::id(id))
            .set_property(property, value)
    };
    let run = |writes: batch::WriteBatch, returned: &'static [&'static str]| {
        db.query(QueryRequest::write(
            writes.returning(returned.iter().copied()),
        ))
    };
    let seeded = run(
        batch::write_batch()
            .var_as("a", user("a@x", "ha"))
            .var_as("b", user("b@x", "hb")),
        &["a", "b"],
    )
    .await
    .unwrap();
    let [a, b] = ["a", "b"].map(|name| seeded[name][0]["$id"].as_u64().unwrap());

    let created = run(
        batch::write_batch()
            .var_as("c", user("a@x", "hb"))
            .var_as("a_moves", set(a, "email", "a2@x"))
            .var_as("b_moves", set(b, "handle", "hb2")),
        &["c"],
    )
    .await
    .unwrap();
    let c = created["c"][0]["$id"].as_u64().unwrap();
    run(
        batch::write_batch()
            .var_as("a_email", set(a, "email", "a@x"))
            .var_as("a_handle", set(a, "handle", "hb"))
            .var_as("c_email", set(c, "email", "a2@x"))
            .var_as("c_handle", set(c, "handle", "ha")),
        &[],
    )
    .await
    .unwrap();
    assert_violation_of(
        run(
            batch::write_batch()
                .var_as("d", user("d@x", "hb2"))
                .var_as("b_moves", set(b, "email", "b2@x")),
            &[],
        )
        .await,
        "handle",
        b,
    );

    assert_eq!(
        owners_of(&db, "email").await,
        BTreeMap::from([
            ("a2@x".to_owned(), vec![c]),
            ("a@x".to_owned(), vec![a]),
            ("b@x".to_owned(), vec![b]),
        ])
    );
    assert_eq!(
        owners_of(&db, "handle").await,
        BTreeMap::from([
            ("ha".to_owned(), vec![c]),
            ("hb".to_owned(), vec![a]),
            ("hb2".to_owned(), vec![b]),
        ])
    );
    for (email, handle, property, owner) in [
        ("a@x", "fresh", "email", a),
        ("a2@x", "fresh", "email", c),
        ("fresh@x", "hb2", "handle", b),
    ] {
        assert_violation_of(
            run(batch::write_batch().var_as("d", user(email, handle)), &[]).await,
            property,
            owner,
        );
    }
}

/// A node leaving the label frees its value for another node in the same
/// request, whichever comes first, while the index is Active or building;
/// moving it back into the label then claims the value again and fails.
#[tokio::test]
async fn a_node_leaving_the_label_frees_its_value_in_one_batch() {
    for state in [IndexState::Active, IndexState::Building] {
        let (db, operation, ids) =
            seeded("unique-relabel", state, &["left@x", "left-first@x"]).await;
        let [left, left_first] = ids[..] else {
            unreachable!("two users were seeded")
        };
        let user =
            |email: &str| traversal::g().add_n(LABEL, vec![("email", PropertyInput::from(email))]);
        let relabel = |id: u64, label: &str| {
            traversal::g()
                .n(NodeRef::id(id))
                .set_property("$label", label)
        };
        let mut added = BTreeMap::new();
        for (email, writes) in [
            (
                "left@x",
                batch::write_batch()
                    .var_as("user", user("left@x"))
                    .var_as("left", relabel(left, "Former")),
            ),
            (
                "left-first@x",
                batch::write_batch()
                    .var_as("left", relabel(left_first, "Former"))
                    .var_as("user", user("left-first@x")),
            ),
        ] {
            let created = db
                .query(QueryRequest::write(writes.returning(["user"])))
                .await
                .unwrap_or_else(|error| panic!("{state:?}: {email}: {error}"));
            added.insert(email, created["user"][0]["$id"].as_u64().unwrap());
        }
        let expected = BTreeMap::from([
            ("left-first@x".to_owned(), vec![added["left-first@x"]]),
            ("left@x".to_owned(), vec![added["left@x"]]),
        ]);
        assert_eq!(owners_of(&db, "email").await, expected, "{state:?}");
        if matches!(state, IndexState::Building) {
            assert_eq!(step_to_end(&db, &operation).await, "succeeded");
            assert_eq!(owners_of(&db, "email").await, expected);
        }
        assert_violation_of(
            db.query(QueryRequest::write(
                batch::write_batch()
                    .var_as("back", relabel(left, LABEL))
                    .returning(Vec::<String>::new()),
            ))
            .await,
            "email",
            added["left@x"],
        );
        assert_eq!(owners_of(&db, "email").await, expected, "{state:?}");
    }
}

/// Writes are judged together only within one flush. An index read between
/// two writes flushes the first on its own, so a request that takes a value
/// and then deletes its owner fails when an index read sits between the
/// two, and commits when the read comes after both.
#[tokio::test]
async fn an_index_read_between_two_writes_judges_the_first_alone() {
    let db = unique_db("unique-read-splits-flush").await;
    let held = add(&db, "held@x").await.unwrap();
    let user = || traversal::g().add_n(LABEL, vec![("email", PropertyInput::from("held@x"))]);
    let read = || {
        traversal::g()
            .n_with_label_where(LABEL, Predicate::eq("email", "other@x"))
            .id()
    };
    let delete = || traversal::g().n(NodeRef::id(held)).drop();
    assert_violation_of(
        db.query(QueryRequest::write(
            batch::write_batch()
                .var_as("user", user())
                .var_as("read", read())
                .var_as("gone", delete())
                .returning(Vec::<String>::new()),
        ))
        .await,
        "email",
        held,
    );
    assert_eq!(
        owners_of(&db, "email").await,
        BTreeMap::from([("held@x".to_owned(), vec![held])])
    );
    let created = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as("user", user())
                .var_as("gone", delete())
                .var_as("read", read())
                .returning(["user"]),
        ))
        .await
        .unwrap();
    assert_eq!(
        owners_of(&db, "email").await,
        BTreeMap::from([(
            "held@x".to_owned(),
            vec![created["user"][0]["$id"].as_u64().unwrap()]
        )])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_inserts_admit_one_owner() {
    let db = unique_db("unique-concurrent-insert").await;
    for round in 0..20 {
        let email = format!("race-{round}@x");
        let mut writers = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let db = Arc::clone(&db);
            let email = email.clone();
            writers.spawn(async move { add(&db, &email).await });
        }
        let results = writers.join_all().await;
        let admitted = results.iter().filter(|result| result.is_ok()).count();
        assert!(admitted <= 1, "round {round}: {results:?}");
    }
    assert_unique(&emails(&db).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_updates_admit_one_owner() {
    let db = unique_db("unique-concurrent-update").await;
    for round in 0..20 {
        let mut ids = Vec::new();
        for writer in 0..8 {
            ids.push(add(&db, &format!("seed-{round}-{writer}@x")).await.unwrap());
        }
        let email = format!("taken-{round}@x");
        let mut writers = tokio::task::JoinSet::new();
        for id in ids {
            let db = Arc::clone(&db);
            let email = email.clone();
            writers.spawn(async move { set_email(&db, id, &email).await });
        }
        let results = writers.join_all().await;
        let admitted = results.iter().filter(|result| result.is_ok()).count();
        assert!(admitted <= 1, "round {round}: {results:?}");
    }
    assert_unique(&emails(&db).await);
}

#[tokio::test]
async fn reopened_database_keeps_enforcing() {
    let root = std::env::temp_dir().join(format!("unique-reopen-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let source = || HelixDbSource::Disk {
        root: root.clone(),
        database: "unique-reopen".to_owned(),
    };
    {
        let db = open(source()).await;
        let operation = create_unique_index(&db, "email").await;
        assert_eq!(finished(&db, &operation).await, "succeeded");
        add(&db, "a@x").await.unwrap();
        db.close().await.unwrap();
    }
    let db = open(source()).await;
    assert_violation(add(&db, "a@x").await);
    assert_unique(&emails(&db).await);
    db.close().await.unwrap();
    std::fs::remove_dir_all(&root).unwrap();
}

#[tokio::test]
async fn build_rejects_existing_duplicates() {
    let db = open(memory("unique-build-existing")).await;
    add(&db, "a@x").await.unwrap();
    add(&db, "a@x").await.unwrap();
    let operation = create_unique_index(&db, "email").await;
    assert_ne!(finished(&db, &operation).await, "succeeded");
    // A failed build enforces nothing, so later writes stay unconstrained.
    add(&db, "b@x").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn writes_during_the_build_never_leave_an_active_index_with_duplicates() {
    for round in 0..10 {
        let db = open(memory(&format!("unique-build-race-{round}"))).await;
        for seed in 0..200 {
            add(&db, &format!("seed-{seed}@x")).await.unwrap();
        }
        add(&db, "a@x").await.unwrap();
        let operation = create_unique_index(&db, "email").await;
        let mut writers = tokio::task::JoinSet::new();
        for _ in 0..4 {
            let db = Arc::clone(&db);
            writers.spawn(async move { add(&db, "a@x").await });
        }
        writers.join_all().await;
        let state = finished(&db, &operation).await;
        let counts = emails(&db).await;
        if state == "succeeded" {
            assert_unique(&counts);
            assert_violation(add(&db, "a@x").await);
        } else {
            assert!(
                counts["a@x"] > 1,
                "round {round}: {state} without duplicates"
            );
        }
    }
}

#[tokio::test]
async fn duplicates_are_rejected_while_the_index_builds() {
    let db = open(memory("unique-while-building")).await;
    seed(&db, "seed", 2_000).await;
    let operation = create_unique_index(&db, "email").await;
    add(&db, "a@x").await.unwrap();
    assert_violation(add(&db, "a@x").await);
    assert_eq!(finished(&db, &operation).await, "succeeded");
    assert_violation(add(&db, "a@x").await);
    assert_unique(&emails(&db).await);
}

#[tokio::test]
async fn a_blocked_build_keeps_rejecting_duplicates_of_claimed_values() {
    let db = open(memory("unique-blocked-still-claims")).await;
    add(&db, "b@x").await.unwrap();
    add(&db, "a@x").await.unwrap();
    add(&db, "a@x").await.unwrap();
    let operation = create_unique_index(&db, "email").await;
    assert_eq!(finished(&db, &operation).await, "blocked");
    // The scan claimed b@x before it met the pre-existing duplicate.
    assert_violation(add(&db, "b@x").await);
    add(&db, "c@x").await.unwrap();
    assert_violation(add(&db, "c@x").await);
}

async fn cypher(db: &HelixDB, query: &str) -> Result<db::cypher::Response, db::cypher::Error> {
    db.cypher(db::cypher::Request::new(query)).await
}

#[tokio::test]
async fn cypher_writes_respect_the_unique_index() {
    let db = unique_db("unique-cypher").await;
    cypher(&db, "CREATE (:User {email: 'a@x'})").await.unwrap();
    let create = cypher(&db, "CREATE (:User {email: 'a@x'})").await;
    let unwind = cypher(&db, "UNWIND ['c@x', 'c@x'] AS e CREATE (:User {email: e})").await;
    cypher(&db, "CREATE (:User {email: 'b@x'})").await.unwrap();
    let set = cypher(&db, "MATCH (u:User {email: 'b@x'}) SET u.email = 'a@x'").await;
    assert!(create.is_err(), "{create:?}");
    assert!(unwind.is_err(), "{unwind:?}");
    assert!(set.is_err(), "{set:?}");
    assert_unique(&emails(&db).await);
}

/// Adds `count` users with distinct emails in batches and returns their IDs.
async fn seed(db: &HelixDB, prefix: &str, count: usize) -> Vec<u64> {
    let mut ids = Vec::with_capacity(count);
    for start in (0..count).step_by(100) {
        let end = (start + 100).min(count);
        let names = (start..end)
            .map(|seed| format!("s{seed}"))
            .collect::<Vec<_>>();
        let created = db
            .query(QueryRequest::write(
                names
                    .iter()
                    .fold(batch::write_batch(), |batch, name| {
                        batch.var_as(
                            name,
                            traversal::g().add_n(
                                LABEL,
                                vec![("email", PropertyInput::from(format!("{prefix}-{name}@x")))],
                            ),
                        )
                    })
                    .returning(names.clone()),
            ))
            .await
            .unwrap();
        ids.extend(
            names
                .iter()
                .map(|name| created[name.as_str()][0]["$id"].as_u64().unwrap()),
        );
    }
    ids
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn build_finishes_under_steady_writes() {
    let db = open(memory("unique-steady-writes")).await;
    let ids = seed(&db, "seed", 20_000).await;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let db = Arc::clone(&db);
        let stop = Arc::clone(&stop);
        tokio::spawn(async move {
            let mut writes = 0_u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let id = ids[(writes as usize * 7_919) % ids.len()];
                // A write that races the build's own transactions may
                // conflict; the writer only needs to keep touching the index.
                let _ = set_email(&db, id, &format!("moved-{writes}@x")).await;
                writes += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            writes
        })
    };
    let operation = create_unique_index(&db, "email").await;
    let outcome = tokio::time::timeout(Duration::from_secs(60), finished(&db, &operation)).await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    writer.await.unwrap();
    assert_eq!(outcome.ok().as_deref(), Some("succeeded"));
}

#[tokio::test]
async fn moving_a_value_to_a_later_node_mid_build_does_not_block() {
    for round in 0..10 {
        let db = open(memory(&format!("unique-move-up-{round}"))).await;
        let low = add(&db, "x@x").await.unwrap();
        for seed in 0..2_000 {
            add(&db, &format!("seed-{seed}@x")).await.unwrap();
        }
        let high = add(&db, "z@x").await.unwrap();
        let operation = create_unique_index(&db, "email").await;
        tokio::time::sleep(Duration::from_millis(round * 2)).await;
        // A write racing one of the build's transactions may lose with a
        // retryable conflict; the move only has to land.
        for (id, email) in [(low, "y@x"), (high, "x@x")] {
            tokio::time::timeout(Duration::from_secs(60), async {
                loop {
                    match set_email(&db, id, email).await {
                        Ok(()) => break,
                        Err(error) if error.is_transaction_conflict() => {}
                        Err(error) => panic!("round {round}: {error}"),
                    }
                }
            })
            .await
            .unwrap_or_else(|_| panic!("round {round}: moving {email} kept conflicting"));
        }
        let state = finished(&db, &operation).await;
        assert_unique(&emails(&db).await);
        assert_eq!(state, "succeeded", "round {round}");
    }
}
