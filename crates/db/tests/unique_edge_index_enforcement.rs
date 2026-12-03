//! A unique edge equality index admits at most one live edge of its label per
//! value, across every pair of endpoints. Each check reads the authoritative
//! edge rows through a label scan, so a broken index cannot hide a duplicate.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use db::error::{ElementKind, HelixDbError};
use db::{HelixDB, HelixDbSource};
use helix_ast::expr::Predicate;
use helix_ast::graph::{EdgeRef, NodeRef};
use helix_ast::index::IndexSpec;
use helix_ast::query::QueryRequest;
use helix_ast::value::{PropertyInput, PropertyValue};
use helix_ast::{batch, traversal};

const LABEL: &str = "PAID";
const KEY: &str = "eventId";

async fn open(source: HelixDbSource) -> Arc<HelixDB> {
    Arc::new(HelixDB::open(source).await.unwrap())
}

fn memory(name: &str) -> HelixDbSource {
    HelixDbSource::InMemory {
        database: name.to_owned(),
    }
}

/// Runs one index DDL statement and returns its operation ID.
async fn ddl(
    db: &HelixDB,
    statement: traversal::Traversal<traversal::Terminal, traversal::WriteEnabled>,
) -> Result<String, HelixDbError> {
    let receipt = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as("operation", statement)
                .returning(["operation"]),
        ))
        .await?;
    Ok(receipt["operation"]["operation_id"]
        .as_str()
        .unwrap()
        .to_owned())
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

async fn create_unique_index(db: &HelixDB) -> String {
    ddl(
        db,
        traversal::g().create_index_if_not_exists(IndexSpec::edge_unique_equality(LABEL, KEY)),
    )
    .await
    .unwrap()
}

async fn unique_db(name: &str) -> Arc<HelixDB> {
    let db = open(memory(name)).await;
    let operation = create_unique_index(&db).await;
    assert_eq!(finished(&db, &operation).await, "succeeded");
    db
}

async fn node(db: &HelixDB) -> u64 {
    let created = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "account",
                    traversal::g()
                        .add_n("Account", Vec::<(&str, PropertyInput)>::new())
                        .id(),
                )
                .returning(["account"]),
        ))
        .await
        .unwrap();
    created["account"][0].as_u64().unwrap()
}

fn add_edge(
    from: u64,
    to: u64,
    key: Option<&str>,
) -> traversal::Traversal<traversal::Terminal, traversal::WriteEnabled> {
    traversal::g()
        .n(NodeRef::id(from))
        .add_e(
            LABEL,
            NodeRef::id(to),
            key.map(|key| (KEY, PropertyInput::from(key)))
                .into_iter()
                .collect(),
        )
        .id()
}

async fn add(db: &HelixDB, from: u64, to: u64, key: &str) -> Result<u64, HelixDbError> {
    let created = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as("edge", add_edge(from, to, Some(key)))
                .returning(["edge"]),
        ))
        .await?;
    Ok(created["edge"][0].as_u64().unwrap())
}

async fn write(
    db: &HelixDB,
    statement: traversal::Traversal<traversal::OnEdges, traversal::WriteEnabled>,
) -> Result<(), HelixDbError> {
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as("written", statement)
            .returning(Vec::<String>::new()),
    ))
    .await
    .map(drop)
}

/// Live edge IDs per key, read from the edge rows of a label scan.
async fn keys(db: &HelixDB) -> BTreeMap<String, Vec<u64>> {
    let rows = db
        .query(QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "rows",
                    traversal::g()
                        .e_with_label(LABEL)
                        .value_map(Some(vec!["$id", KEY])),
                )
                .returning(["rows"]),
        ))
        .await
        .unwrap();
    rows["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| Some((row[KEY].as_str()?, row["$id"].as_u64()?)))
        .fold(BTreeMap::new(), |mut owners, (key, id)| {
            owners
                .entry(key.to_owned())
                .or_insert_with(Vec::new)
                .push(id);
            owners
        })
}

async fn edge_count(db: &HelixDB) -> u64 {
    let counted = db
        .query(QueryRequest::read(
            batch::read_batch()
                .var_as("count", traversal::g().e_with_label(LABEL).count())
                .returning(["count"]),
        ))
        .await
        .unwrap();
    counted["count"].as_u64().unwrap()
}

fn assert_unique(owners: &BTreeMap<String, Vec<u64>>) {
    let duplicated = owners
        .iter()
        .filter(|(_, ids)| ids.len() > 1)
        .collect::<Vec<_>>();
    assert!(duplicated.is_empty(), "duplicate live keys: {duplicated:?}");
}

fn assert_violation(result: Result<impl std::fmt::Debug, HelixDbError>) {
    assert!(
        matches!(
            result,
            Err(HelixDbError::UniqueConstraintViolation {
                element: ElementKind::Edge,
                ..
            })
        ),
        "{result:?}"
    );
}

#[tokio::test]
async fn a_second_edge_with_a_taken_key_fails_and_leaves_one_edge() {
    let db = unique_db("unique-edge-separate").await;
    let (a, b) = (node(&db).await, node(&db).await);
    let first = add(&db, a, b, "evt-1").await.unwrap();
    let second = add(&db, a, b, "evt-1").await;
    let Err(HelixDbError::UniqueConstraintViolation {
        element: ElementKind::Edge,
        ref label,
        ref property,
        existing_id,
        attempted_id,
        ..
    }) = second
    else {
        panic!("duplicate edge key must conflict: {second:?}");
    };
    assert_eq!((label.as_str(), property.as_str()), (LABEL, KEY));
    assert_eq!(existing_id, first);
    assert_ne!(attempted_id, first);
    let message = second.unwrap_err().to_string();
    assert!(
        message.contains(&format!(
            "existing edge {first}, attempted edge {attempted_id}"
        )),
        "{message}"
    );
    assert!(
        !message.contains("evt-1"),
        "the value never leaks: {message}"
    );
    assert_eq!(
        keys(&db).await,
        BTreeMap::from([("evt-1".to_owned(), vec![first])])
    );
    assert_eq!(edge_count(&db).await, 1);
}

#[tokio::test]
async fn uniqueness_spans_every_pair_of_endpoints() {
    let db = unique_db("unique-edge-endpoints").await;
    let (a, b, c) = (node(&db).await, node(&db).await, node(&db).await);
    add(&db, a, b, "evt-1").await.unwrap();
    assert_violation(add(&db, c, a, "evt-1").await);
    assert_violation(add(&db, b, b, "evt-1").await);
    assert_eq!(edge_count(&db).await, 1);
}

#[tokio::test]
async fn distinct_keys_allow_parallel_edges_between_the_same_endpoints() {
    let db = unique_db("unique-edge-parallel").await;
    let (a, b) = (node(&db).await, node(&db).await);
    let first = add(&db, a, b, "evt-1").await.unwrap();
    let second = add(&db, a, b, "evt-2").await.unwrap();
    assert_ne!(first, second);
    assert_eq!(
        keys(&db).await,
        BTreeMap::from([
            ("evt-1".to_owned(), vec![first]),
            ("evt-2".to_owned(), vec![second]),
        ])
    );
}

#[tokio::test]
async fn edges_without_a_value_are_never_claimed() {
    let db = unique_db("unique-edge-absent").await;
    let (a, b) = (node(&db).await, node(&db).await);
    for _ in 0..3 {
        db.query(QueryRequest::write(
            batch::write_batch()
                .var_as("edge", add_edge(a, b, None))
                .returning(Vec::<String>::new()),
        ))
        .await
        .unwrap();
    }
    assert_eq!(edge_count(&db).await, 3);
    assert!(keys(&db).await.is_empty());
}

#[tokio::test]
async fn one_batch_rejects_two_claims_of_one_key() {
    let db = unique_db("unique-edge-same-batch").await;
    let (a, b) = (node(&db).await, node(&db).await);
    assert_violation(
        db.query(QueryRequest::write(
            batch::write_batch()
                .var_as("first", add_edge(a, b, Some("evt-1")))
                .var_as("second", add_edge(b, a, Some("evt-1")))
                .returning(Vec::<String>::new()),
        ))
        .await,
    );
    assert_eq!(edge_count(&db).await, 0);
}

#[tokio::test]
async fn set_property_rejects_a_taken_key_and_allows_its_own() {
    let db = unique_db("unique-edge-set-property").await;
    let (a, b) = (node(&db).await, node(&db).await);
    let first = add(&db, a, b, "evt-1").await.unwrap();
    let second = add(&db, a, b, "evt-2").await.unwrap();
    let set = |id: u64, key: &str| traversal::g().e(EdgeRef::id(id)).set_property(KEY, key);
    assert_violation(write(&db, set(second, "evt-1")).await);
    write(&db, set(first, "evt-1")).await.unwrap();
    write(&db, set(first, "evt-3")).await.unwrap();
    write(&db, set(second, "evt-1")).await.unwrap();
    assert_eq!(
        keys(&db).await,
        BTreeMap::from([
            ("evt-1".to_owned(), vec![second]),
            ("evt-3".to_owned(), vec![first]),
        ])
    );
}

#[tokio::test]
async fn deleting_or_clearing_an_edge_releases_its_key() {
    let db = unique_db("unique-edge-release").await;
    let (a, b) = (node(&db).await, node(&db).await);
    let first = add(&db, a, b, "evt-1").await.unwrap();
    write(&db, traversal::g().e(EdgeRef::id(first)).drop())
        .await
        .unwrap();
    let second = add(&db, a, b, "evt-1").await.unwrap();
    write(
        &db,
        traversal::g().e(EdgeRef::id(second)).remove_property(KEY),
    )
    .await
    .unwrap();
    let third = add(&db, b, a, "evt-1").await.unwrap();
    assert_eq!(
        keys(&db).await,
        BTreeMap::from([("evt-1".to_owned(), vec![third])])
    );
}

#[tokio::test]
async fn deleting_an_endpoint_node_releases_its_edges_keys() {
    let db = unique_db("unique-edge-endpoint-delete").await;
    let (a, b, c) = (node(&db).await, node(&db).await, node(&db).await);
    add(&db, a, b, "evt-1").await.unwrap();
    add(&db, c, a, "evt-2").await.unwrap();
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as("gone", traversal::g().n(NodeRef::id(a)).drop())
            .returning(Vec::<String>::new()),
    ))
    .await
    .unwrap();
    assert_eq!(edge_count(&db).await, 0);
    let first = add(&db, b, c, "evt-1").await.unwrap();
    let second = add(&db, c, b, "evt-2").await.unwrap();
    assert_eq!(
        keys(&db).await,
        BTreeMap::from([
            ("evt-1".to_owned(), vec![first]),
            ("evt-2".to_owned(), vec![second]),
        ])
    );
}

#[tokio::test]
async fn reads_filtered_by_a_unique_key_return_exactly_its_edge() {
    let db = unique_db("unique-edge-reads").await;
    let (a, b) = (node(&db).await, node(&db).await);
    let first = add(&db, a, b, "evt-1").await.unwrap();
    let second = add(&db, a, b, "evt-2").await.unwrap();
    let read = |predicate: Predicate| {
        QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "ids",
                    traversal::g()
                        .e_with_label_where(LABEL, predicate.clone())
                        .id(),
                )
                .var_as(
                    "count",
                    traversal::g().e_with_label_where(LABEL, predicate).count(),
                )
                .returning(["ids", "count"]),
        )
    };
    for (predicate, expected) in [
        (Predicate::eq(KEY, "evt-1"), vec![first]),
        (Predicate::eq(KEY, "evt-2"), vec![second]),
        (Predicate::eq(KEY, "missing"), vec![]),
        (
            Predicate::is_in(
                KEY,
                PropertyValue::Array(vec![
                    PropertyValue::from("evt-1"),
                    PropertyValue::from("evt-2"),
                ]),
            ),
            vec![first, second],
        ),
    ] {
        let response = db.query(read(predicate.clone())).await.unwrap();
        let mut ids = response["ids"]
            .as_array()
            .unwrap()
            .iter()
            .map(|id| id.as_u64().unwrap())
            .collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, expected, "{predicate:?}");
        assert_eq!(
            response["count"].as_u64(),
            Some(expected.len() as u64),
            "{predicate:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn racing_writers_with_one_key_leave_exactly_one_edge() {
    let db = unique_db("unique-edge-concurrent-insert").await;
    let (a, b) = (node(&db).await, node(&db).await);
    for round in 0..20 {
        let key = format!("race-{round}");
        let mut writers = tokio::task::JoinSet::new();
        for writer in 0..8_u64 {
            let db = Arc::clone(&db);
            let key = key.clone();
            // Half the writers reverse the endpoints: the key is unique per
            // label, not per pair.
            let (from, to) = if writer % 2 == 0 { (a, b) } else { (b, a) };
            // A retryable conflict says nothing about the key, so each writer
            // retries until it either owns the key or is told it is taken.
            writers.spawn(async move {
                loop {
                    match add(&db, from, to, &key).await {
                        Err(error) if error.is_transaction_conflict() => {}
                        result => break result,
                    }
                }
            });
        }
        let results = writers.join_all().await;
        let admitted = results
            .iter()
            .filter_map(|result| result.as_ref().ok())
            .collect::<Vec<_>>();
        assert_eq!(admitted.len(), 1, "round {round}: {results:?}");
        results
            .iter()
            .filter_map(|result| result.as_ref().err())
            .for_each(|error| {
                assert!(
                    matches!(
                        error,
                        HelixDbError::UniqueConstraintViolation {
                            element: ElementKind::Edge,
                            existing_id,
                            ..
                        } if existing_id == admitted[0]
                    ),
                    "round {round}: {error}"
                );
            });
        assert_eq!(keys(&db).await[&key], vec![*admitted[0]], "round {round}");
    }
    assert_unique(&keys(&db).await);
    assert_eq!(edge_count(&db).await, 20);
}

#[tokio::test]
async fn reopened_database_keeps_enforcing() {
    let root = std::env::temp_dir().join(format!("unique-edge-reopen-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let source = || HelixDbSource::Disk {
        root: root.clone(),
        database: "unique-edge-reopen".to_owned(),
    };
    let (a, b) = {
        let db = open(source()).await;
        let operation = create_unique_index(&db).await;
        assert_eq!(finished(&db, &operation).await, "succeeded");
        let (a, b) = (node(&db).await, node(&db).await);
        add(&db, a, b, "evt-1").await.unwrap();
        db.close().await.unwrap();
        (a, b)
    };
    let db = open(source()).await;
    assert_violation(add(&db, b, a, "evt-1").await);
    assert_unique(&keys(&db).await);
    db.close().await.unwrap();
    std::fs::remove_dir_all(&root).unwrap();
}

#[tokio::test]
async fn building_over_existing_duplicate_edges_fails() {
    let db = open(memory("unique-edge-build-existing")).await;
    let (a, b) = (node(&db).await, node(&db).await);
    add(&db, a, b, "evt-1").await.unwrap();
    add(&db, b, a, "evt-1").await.unwrap();
    let operation = create_unique_index(&db).await;
    assert_ne!(finished(&db, &operation).await, "succeeded");
    // A failed build enforces nothing new, so distinct keys stay writable.
    add(&db, a, b, "evt-2").await.unwrap();
}

#[tokio::test]
async fn drop_names_the_uniqueness_it_removes() {
    let db = unique_db("unique-edge-drop").await;
    let (a, b) = (node(&db).await, node(&db).await);
    add(&db, a, b, "evt-1").await.unwrap();
    let wrong = ddl(
        &db,
        traversal::g().drop_index(IndexSpec::edge_equality(LABEL, KEY)),
    )
    .await;
    assert!(
        matches!(wrong, Err(HelixDbError::IndexNotFound(_))),
        "{wrong:?}"
    );
    assert_violation(add(&db, a, b, "evt-1").await);

    let dropped = ddl(
        &db,
        traversal::g().drop_index(IndexSpec::edge_unique_equality(LABEL, KEY)),
    )
    .await
    .unwrap();
    assert_eq!(finished(&db, &dropped).await, "succeeded");
    add(&db, a, b, "evt-1").await.unwrap();

    // The same key can now carry a non-unique index over the duplicates.
    let plain = ddl(
        &db,
        traversal::g().create_index_if_not_exists(IndexSpec::edge_equality(LABEL, KEY)),
    )
    .await
    .unwrap();
    assert_eq!(finished(&db, &plain).await, "succeeded");
    add(&db, a, b, "evt-1").await.unwrap();
    assert_eq!(keys(&db).await["evt-1"].len(), 3);
}

#[tokio::test]
async fn a_node_unique_index_with_the_same_names_is_independent() {
    let db = unique_db("unique-edge-node-namesake").await;
    let operation = ddl(
        &db,
        traversal::g().create_index_if_not_exists(IndexSpec::node_unique_equality(LABEL, KEY)),
    )
    .await
    .unwrap();
    assert_eq!(finished(&db, &operation).await, "succeeded");
    let add_node = || {
        db.query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "node",
                    traversal::g().add_n(LABEL, vec![(KEY, PropertyInput::from("evt-1"))]),
                )
                .returning(Vec::<String>::new()),
        ))
    };
    add_node().await.unwrap();
    let (a, b) = (node(&db).await, node(&db).await);
    add(&db, a, b, "evt-1").await.unwrap();
    assert!(matches!(
        add_node().await,
        Err(HelixDbError::UniqueConstraintViolation {
            element: ElementKind::Node,
            ..
        })
    ));
    assert_violation(add(&db, b, a, "evt-1").await);
}

async fn cypher(db: &HelixDB, query: &str) -> Result<db::cypher::Response, db::cypher::Error> {
    db.cypher(db::cypher::Request::new(query)).await
}

#[tokio::test]
async fn cypher_writes_respect_the_unique_index() {
    let db = unique_db("unique-edge-cypher").await;
    cypher(
        &db,
        "CREATE (:Account)-[:PAID {eventId: 'evt-1'}]->(:Account)",
    )
    .await
    .unwrap();
    let create = cypher(
        &db,
        "CREATE (:Account)-[:PAID {eventId: 'evt-1'}]->(:Account)",
    )
    .await;
    let unwind = cypher(
        &db,
        "UNWIND ['evt-2', 'evt-2'] AS e CREATE (:Account)-[:PAID {eventId: e}]->(:Account)",
    )
    .await;
    cypher(
        &db,
        "CREATE (:Account)-[:PAID {eventId: 'evt-3'}]->(:Account)",
    )
    .await
    .unwrap();
    let set = cypher(
        &db,
        "MATCH ()-[r:PAID {eventId: 'evt-3'}]->() SET r.eventId = 'evt-1'",
    )
    .await;
    assert!(create.is_err(), "{create:?}");
    assert!(unwind.is_err(), "{unwind:?}");
    assert!(set.is_err(), "{set:?}");
    let owners = keys(&db).await;
    assert_unique(&owners);
    assert_eq!(
        owners.keys().map(String::as_str).collect::<Vec<_>>(),
        vec!["evt-1", "evt-3"]
    );
}
