//! A unique edge equality index admits at most one live edge of its label per
//! value, across every pair of endpoints. Each check reads the authoritative
//! edge rows through a label scan, so a broken index cannot hide a duplicate.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use db::config;
use db::error::{ElementKind, HelixDbError};
use db::query_service::{HelixQueryService, QueryMode};
use db::{HelixDB, HelixDbSource};
use helix_ast::expr::Predicate;
use helix_ast::graph::{EdgeRef, NodeRef};
use helix_ast::index::IndexSpec;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::value::{PropertyInput, PropertyValue};
use helix_ast::{batch, traversal};
use helix_db_testkit::gated_wal::GatedWalStore;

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

/// Sets `id`'s key, retrying retryable conflicts with concurrent writers.
async fn set_key(db: &HelixDB, id: u64, key: &str) -> Result<(), HelixDbError> {
    loop {
        match write(db, traversal::g().e(EdgeRef::id(id)).set_property(KEY, key)).await {
            Err(error) if error.is_transaction_conflict() => {}
            result => break result,
        }
    }
}

/// Adds `count` edges from `from` to `to` with distinct keys in batches and
/// returns their IDs.
async fn seed(db: &HelixDB, from: u64, to: u64, prefix: &str, count: usize) -> Vec<u64> {
    let mut ids = Vec::with_capacity(count);
    for start in (0..count).step_by(100) {
        let names = (start..(start + 100).min(count))
            .map(|seed| format!("s{seed}"))
            .collect::<Vec<_>>();
        let created = db
            .query(QueryRequest::write(
                names
                    .iter()
                    .fold(batch::write_batch(), |batch, name| {
                        batch.var_as(name, add_edge(from, to, Some(&format!("{prefix}-{name}"))))
                    })
                    .returning(names.clone()),
            ))
            .await
            .unwrap();
        ids.extend(
            names
                .iter()
                .map(|name| created[name.as_str()][0].as_u64().unwrap()),
        );
    }
    ids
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

#[tokio::test]
async fn for_each_rejects_duplicate_items() {
    let db = unique_db("unique-edge-for-each").await;
    let (a, b) = (node(&db).await, node(&db).await);
    let item = |key: &str| {
        QueryValue::Object(BTreeMap::from([(
            "key".to_owned(),
            QueryValue::String(key.to_owned()),
        )]))
    };
    let insert = |items: Vec<QueryValue>| {
        QueryRequest::write(
            batch::write_batch()
                .for_each_param(
                    "items",
                    batch::write_batch().var_as(
                        "edge",
                        traversal::g().n(NodeRef::id(a)).add_e(
                            LABEL,
                            NodeRef::id(b),
                            vec![(KEY, PropertyInput::param("key"))],
                        ),
                    ),
                )
                .returning(Vec::<String>::new()),
        )
        .with_parameter_value("items", QueryValue::Array(items))
    };
    assert_violation(
        db.query(insert(vec![item("evt-1"), item("evt-2"), item("evt-1")]))
            .await,
    );
    // The whole batch rolls back, including the items before the duplicate.
    assert_eq!(edge_count(&db).await, 0);
    db.query(insert(vec![item("evt-1"), item("evt-2")]))
        .await
        .unwrap();
    assert_violation(db.query(insert(vec![item("evt-3"), item("evt-2")])).await);
    let owners = keys(&db).await;
    assert_unique(&owners);
    assert_eq!(
        owners.keys().map(String::as_str).collect::<Vec<_>>(),
        vec!["evt-1", "evt-2"]
    );
}

#[tokio::test]
async fn drop_and_reclaim_in_one_batch() {
    let db = unique_db("unique-edge-drop-reclaim").await;
    let (a, b) = (node(&db).await, node(&db).await);
    let first = add(&db, a, b, "evt-1").await.unwrap();
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as("gone", traversal::g().e(EdgeRef::id(first)).drop())
            .var_as("edge", add_edge(b, a, Some("evt-1")))
            .returning(Vec::<String>::new()),
    ))
    .await
    .unwrap();
    let owners = keys(&db).await;
    assert_eq!(owners.len(), 1);
    assert_eq!(owners["evt-1"].len(), 1);
    assert_ne!(owners["evt-1"], vec![first]);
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
/// it builds, after its scan claimed every seeded key.
#[derive(Debug, Clone, Copy)]
enum IndexState {
    Active,
    Building,
}

/// Seeds two accounts and one edge between them per key on a stepped
/// store, then steps its unique index to `state`. Returns the index
/// operation, the two accounts and the seeded edge IDs.
async fn seeded(db: &HelixDB, state: IndexState, keys: &[&str]) -> (String, (u64, u64), Vec<u64>) {
    let (a, b) = (node(db).await, node(db).await);
    let mut ids = Vec::with_capacity(keys.len());
    for key in keys {
        ids.push(add(db, a, b, key).await.unwrap());
    }
    let operation = create_unique_index(db).await;
    match state {
        IndexState::Active => assert_eq!(step_to_end(db, &operation).await, "succeeded"),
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
    (operation, (a, b), ids)
}

/// Steps a stepped store's index operation until no work remains and
/// returns its terminal status.
async fn step_to_end(db: &HelixDB, operation_id: &str) -> String {
    while db.process_secondary_index_lifecycle_once().await.unwrap() {}
    finished(db, operation_id).await
}

/// A request is judged by the keys it leaves: one that hands a key from one
/// edge to another commits whichever it writes first, while the index is
/// Active or building, and only two live edges with one key fail it.
#[tokio::test]
async fn one_batch_commits_its_final_state_in_any_order() {
    for state in [IndexState::Active, IndexState::Building] {
        let db = stepped(&format!("unique-edge-final-state-{state:?}")).await;
        let (operation, (a, b), ids) = seeded(
            &db,
            state,
            &[
                "add-drop", "move", "swap-1", "swap-2", "drop-add", "released",
            ],
        )
        .await;
        let [add_drop, moved, swap_1, swap_2, drop_add, released] = ids[..] else {
            unreachable!("six edges were seeded")
        };
        let set = |id: u64, key: &str| traversal::g().e(EdgeRef::id(id)).set_property(KEY, key);
        let delete = |id: u64| traversal::g().e(EdgeRef::id(id)).drop();
        let run = |writes: batch::WriteBatch, returned: &'static [&'static str]| {
            db.query(QueryRequest::write(
                writes.returning(returned.iter().copied()),
            ))
        };
        let mut added = BTreeMap::new();
        for (key, writes) in [
            (
                "add-drop",
                batch::write_batch()
                    .var_as("edge", add_edge(b, a, Some("add-drop")))
                    .var_as("gone", delete(add_drop)),
            ),
            (
                "move",
                batch::write_batch()
                    .var_as("edge", add_edge(b, a, Some("move")))
                    .var_as("moved", set(moved, "moved")),
            ),
            (
                "drop-add",
                batch::write_batch()
                    .var_as("gone", delete(drop_add))
                    .var_as("edge", add_edge(b, a, Some("drop-add"))),
            ),
        ] {
            let created = run(writes, &["edge"])
                .await
                .unwrap_or_else(|error| panic!("{state:?}: {key}: {error}"));
            added.insert(key, created["edge"][0].as_u64().unwrap());
        }
        run(
            batch::write_batch()
                .var_as("first", set(swap_1, "swap-2"))
                .var_as("second", set(swap_2, "swap-1")),
            &[],
        )
        .await
        .unwrap_or_else(|error| panic!("{state:?}: swap: {error}"));
        for writes in [
            batch::write_batch()
                .var_as("first", add_edge(a, b, Some("dup")))
                .var_as("second", add_edge(b, a, Some("dup"))),
            batch::write_batch()
                .var_as("gone", delete(released))
                .var_as("first", add_edge(a, b, Some("released")))
                .var_as("second", add_edge(b, a, Some("released"))),
        ] {
            assert_violation(run(writes, &[]).await);
        }

        let expected = BTreeMap::from([
            ("add-drop".to_owned(), vec![added["add-drop"]]),
            ("drop-add".to_owned(), vec![added["drop-add"]]),
            ("move".to_owned(), vec![added["move"]]),
            ("moved".to_owned(), vec![moved]),
            ("released".to_owned(), vec![released]),
            ("swap-1".to_owned(), vec![swap_2]),
            ("swap-2".to_owned(), vec![swap_1]),
        ]);
        assert_eq!(keys(&db).await, expected, "{state:?}");
        if matches!(state, IndexState::Building) {
            assert_eq!(step_to_end(&db, &operation).await, "succeeded");
            assert_eq!(keys(&db).await, expected);
        }
        for (key, owner) in &expected {
            let duplicate = add(&db, a, b, key).await;
            assert!(
                matches!(
                    duplicate,
                    Err(HelixDbError::UniqueConstraintViolation {
                        element: ElementKind::Edge,
                        existing_id,
                        ..
                    }) if vec![existing_id] == *owner
                ),
                "{state:?}: {key} lost its claim: {duplicate:?}"
            );
        }
    }
}

/// Cypher statements that hand a key between relationships commit, while the
/// index is Active or building: a CREATE before the DELETE that frees its
/// key, and one SET that swaps two keys.
#[tokio::test]
async fn cypher_statements_commit_their_final_state_in_any_order() {
    for state in [IndexState::Active, IndexState::Building] {
        let db = stepped(&format!("unique-edge-cypher-final-state-{state:?}")).await;
        let (operation, _, ids) = seeded(&db, state, &["cy-old", "cy-1", "cy-2", "cy-taken"]).await;
        let [old, first, second, taken] = ids[..] else {
            unreachable!("four edges were seeded")
        };
        for statement in [
            "MATCH ()-[old:PAID {eventId: 'cy-old'}]->() \
             CREATE (:Account)-[:PAID {eventId: 'cy-old'}]->(:Account) DELETE old",
            "MATCH ()-[x:PAID {eventId: 'cy-1'}]->(), ()-[y:PAID {eventId: 'cy-2'}]->() \
             SET x.eventId = 'cy-2', y.eventId = 'cy-1'",
        ] {
            cypher(&db, statement)
                .await
                .unwrap_or_else(|error| panic!("{state:?}: {statement}: {error}"));
        }
        for statement in [
            "CREATE (:Account)-[:PAID {eventId: 'cy-dup'}]->(:Account), \
             (:Account)-[:PAID {eventId: 'cy-dup'}]->(:Account)",
            "MATCH ()-[old:PAID {eventId: 'cy-taken'}]->() \
             CREATE (:Account)-[:PAID {eventId: 'cy-taken'}]->(:Account)",
        ] {
            let result = cypher(&db, statement).await;
            assert!(
                matches!(
                    result,
                    Err(db::cypher::Error::Storage(
                        HelixDbError::UniqueConstraintViolation {
                            element: ElementKind::Edge,
                            ..
                        }
                    ))
                ),
                "{state:?}: {statement}: {result:?}"
            );
        }
        let owners = keys(&db).await;
        assert_eq!(
            owners.keys().map(String::as_str).collect::<Vec<_>>(),
            vec!["cy-1", "cy-2", "cy-old", "cy-taken"],
            "{state:?}"
        );
        assert_ne!(owners["cy-old"], vec![old], "{state:?}");
        assert_eq!(owners["cy-1"], vec![second], "{state:?}");
        assert_eq!(owners["cy-2"], vec![first], "{state:?}");
        assert_eq!(owners["cy-taken"], vec![taken], "{state:?}");
        if matches!(state, IndexState::Building) {
            assert_eq!(step_to_end(&db, &operation).await, "succeeded");
            assert_eq!(keys(&db).await, owners);
        }
    }
}

/// One request that changes a unique node index and a unique edge index is
/// judged by each one's final values, with the edge index Active or
/// building.
/// Deleting an account frees its handle and, through the edges the delete
/// takes with it, their keys, even after the request claimed both, and a
/// duplicate on either index fails the whole request.
#[tokio::test]
async fn one_batch_judges_node_and_edge_unique_indexes_by_their_final_state() {
    for state in [IndexState::Active, IndexState::Building] {
        let db = stepped(&format!("unique-edge-and-node-{state:?}")).await;
        let handles = ddl(
            &db,
            traversal::g()
                .create_index_if_not_exists(IndexSpec::node_unique_equality("Account", "handle")),
        )
        .await
        .unwrap();
        assert_eq!(step_to_end(&db, &handles).await, "succeeded");
        let (operation, (a, b), ids) = seeded(&db, state, &["paid"]).await;
        let [paid] = ids[..] else {
            unreachable!("one edge was seeded")
        };
        let set_handle = |id: u64, handle: &str| {
            traversal::g()
                .n(NodeRef::id(id))
                .set_property("handle", handle)
        };
        let run = |writes: batch::WriteBatch, returned: &'static [&'static str]| {
            db.query(QueryRequest::write(
                writes.returning(returned.iter().copied()),
            ))
        };
        run(
            batch::write_batch()
                .var_as("a", set_handle(a, "a"))
                .var_as("b", set_handle(b, "b")),
            &[],
        )
        .await
        .unwrap();
        let account = |handle: &str| {
            traversal::g().add_n("Account", vec![("handle", PropertyInput::from(handle))])
        };
        let created = run(
            batch::write_batch()
                .var_as("c", account("a"))
                .var_as(
                    "edge",
                    traversal::g()
                        .n(NodeRef::var("c"))
                        .add_e(
                            LABEL,
                            NodeRef::id(b),
                            vec![(KEY, PropertyInput::from("paid"))],
                        )
                        .id(),
                )
                .var_as("gone", traversal::g().n(NodeRef::id(a)).drop()),
            &["c", "edge"],
        )
        .await
        .unwrap_or_else(|error| panic!("{state:?}: {error}"));
        let c = created["c"][0]["$id"].as_u64().unwrap();
        let edge = created["edge"][0].as_u64().unwrap();
        for (writes, element, existing) in [
            (
                batch::write_batch()
                    .var_as("d", account("a"))
                    .var_as("edge", add_edge(b, c, Some("fresh"))),
                ElementKind::Node,
                c,
            ),
            (
                batch::write_batch()
                    .var_as("d", account("fresh"))
                    .var_as("edge", add_edge(c, b, Some("paid"))),
                ElementKind::Edge,
                edge,
            ),
        ] {
            let result = run(writes, &[]).await;
            assert!(
                matches!(
                    &result,
                    Err(HelixDbError::UniqueConstraintViolation {
                        element: violated,
                        existing_id,
                        ..
                    }) if *violated == element && *existing_id == existing
                ),
                "{state:?}: {result:?}"
            );
        }

        let expected = BTreeMap::from([("paid".to_owned(), vec![edge])]);
        assert_ne!(edge, paid);
        assert_eq!(keys(&db).await, expected, "{state:?}");
        if matches!(state, IndexState::Building) {
            assert_eq!(step_to_end(&db, &operation).await, "succeeded");
            assert_eq!(keys(&db).await, expected);
        }
        let accounts = db
            .query(QueryRequest::read(
                batch::read_batch()
                    .var_as(
                        "accounts",
                        traversal::g()
                            .n_with_label("Account")
                            .value_map(Some(vec!["$id", "handle"])),
                    )
                    .returning(["accounts"]),
            ))
            .await
            .unwrap();
        let mut handles = accounts["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                (
                    row["handle"].as_str().unwrap().to_owned(),
                    row["$id"].as_u64().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        handles.sort_unstable();
        assert_eq!(
            handles,
            vec![("a".to_owned(), c), ("b".to_owned(), b)],
            "{state:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn racing_updates_to_one_key_leave_exactly_one_owner() {
    let db = unique_db("unique-edge-concurrent-update").await;
    let (a, b) = (node(&db).await, node(&db).await);
    for round in 0..20 {
        let ids = seed(&db, a, b, &format!("seed-{round}"), 8).await;
        let key = format!("taken-{round}");
        let mut writers = tokio::task::JoinSet::new();
        for id in ids {
            let db = Arc::clone(&db);
            let key = key.clone();
            writers.spawn(async move { (id, set_key(&db, id, &key).await) });
        }
        let results = writers.join_all().await;
        let admitted = results
            .iter()
            .filter(|(_, result)| result.is_ok())
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();
        assert_eq!(admitted.len(), 1, "round {round}: {results:?}");
        for (_, result) in &results {
            let Err(error) = result else { continue };
            assert!(
                matches!(
                    error,
                    HelixDbError::UniqueConstraintViolation {
                        element: ElementKind::Edge,
                        existing_id,
                        ..
                    } if *existing_id == admitted[0]
                ),
                "round {round}: {error}"
            );
        }
        assert_eq!(keys(&db).await[&key], admitted, "round {round}");
    }
    assert_unique(&keys(&db).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn writes_during_the_build_never_leave_an_active_index_with_duplicates() {
    for round in 0..10 {
        let db = open(memory(&format!("unique-edge-build-race-{round}"))).await;
        let (a, b) = (node(&db).await, node(&db).await);
        seed(&db, a, b, "seed", 200).await;
        add(&db, a, b, "evt-1").await.unwrap();
        let operation = create_unique_index(&db).await;
        let mut writers = tokio::task::JoinSet::new();
        for writer in 0..4_u64 {
            let db = Arc::clone(&db);
            let (from, to) = if writer % 2 == 0 { (a, b) } else { (b, a) };
            writers.spawn(async move { add(&db, from, to, "evt-1").await });
        }
        writers.join_all().await;
        let state = finished(&db, &operation).await;
        let owners = keys(&db).await;
        if state == "succeeded" {
            assert_unique(&owners);
            assert_violation(add(&db, a, b, "evt-1").await);
        } else {
            assert!(
                owners["evt-1"].len() > 1,
                "round {round}: {state} without duplicates"
            );
        }
    }
}

#[tokio::test]
async fn duplicates_are_rejected_while_the_index_builds() {
    let db = open(memory("unique-edge-while-building")).await;
    let (a, b) = (node(&db).await, node(&db).await);
    seed(&db, a, b, "seed", 2_000).await;
    let operation = create_unique_index(&db).await;
    add(&db, a, b, "evt-1").await.unwrap();
    assert_violation(add(&db, b, a, "evt-1").await);
    assert_eq!(finished(&db, &operation).await, "succeeded");
    assert_violation(add(&db, b, a, "evt-1").await);
    assert_unique(&keys(&db).await);
}

#[tokio::test]
async fn a_blocked_build_keeps_rejecting_duplicates_of_claimed_keys() {
    let db = open(memory("unique-edge-blocked-still-claims")).await;
    let (a, b) = (node(&db).await, node(&db).await);
    add(&db, a, b, "evt-b").await.unwrap();
    add(&db, a, b, "evt-a").await.unwrap();
    add(&db, b, a, "evt-a").await.unwrap();
    let operation = create_unique_index(&db).await;
    assert_eq!(finished(&db, &operation).await, "blocked");
    // The scan claimed evt-b before it met the pre-existing duplicate.
    assert_violation(add(&db, b, a, "evt-b").await);
    add(&db, a, b, "evt-c").await.unwrap();
    assert_violation(add(&db, b, a, "evt-c").await);
    assert_eq!(keys(&db).await["evt-a"].len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn build_finishes_under_steady_writes() {
    let db = open(memory("unique-edge-steady-writes")).await;
    let (a, b) = (node(&db).await, node(&db).await);
    let ids = seed(&db, a, b, "seed", 20_000).await;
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
                let _ = write(
                    &db,
                    traversal::g()
                        .e(EdgeRef::id(id))
                        .set_property(KEY, format!("moved-{writes}")),
                )
                .await;
                writes += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            writes
        })
    };
    let operation = create_unique_index(&db).await;
    let outcome = tokio::time::timeout(Duration::from_secs(60), finished(&db, &operation)).await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    writer.await.unwrap();
    assert_eq!(outcome.ok().as_deref(), Some("succeeded"));
    assert_unique(&keys(&db).await);
}

#[tokio::test]
async fn moving_a_key_to_a_later_edge_mid_build_does_not_block() {
    for round in 0..10 {
        let db = open(memory(&format!("unique-edge-move-up-{round}"))).await;
        let (a, b) = (node(&db).await, node(&db).await);
        let low = add(&db, a, b, "evt-x").await.unwrap();
        seed(&db, a, b, "seed", 2_000).await;
        let high = add(&db, b, a, "evt-z").await.unwrap();
        let operation = create_unique_index(&db).await;
        tokio::time::sleep(Duration::from_millis(round * 2)).await;
        // A write racing one of the build's transactions may lose with a
        // retryable conflict; the move only has to land.
        for (id, key) in [(low, "evt-y"), (high, "evt-x")] {
            tokio::time::timeout(Duration::from_secs(60), set_key(&db, id, key))
                .await
                .unwrap_or_else(|_| panic!("round {round}: moving {key} kept conflicting"))
                .unwrap_or_else(|error| panic!("round {round}: {error}"));
        }
        let state = finished(&db, &operation).await;
        let owners = keys(&db).await;
        assert_unique(&owners);
        assert_eq!(owners["evt-x"], vec![high], "round {round}");
        assert_eq!(owners["evt-y"], vec![low], "round {round}");
        assert_eq!(state, "succeeded", "round {round}");
    }
}

/// Unique and non-unique indexes on one label and key share an identity:
/// either one refuses the other while it exists, and each can replace the
/// other once dropped, the unique one only over data without duplicates.
#[tokio::test]
async fn unique_and_non_unique_indexes_replace_each_other() {
    let db = open(memory("unique-edge-swap")).await;
    let (a, b) = (node(&db).await, node(&db).await);
    let plain = |create: bool| {
        if create {
            traversal::g().create_index_if_not_exists(IndexSpec::edge_equality(LABEL, KEY))
        } else {
            traversal::g().drop_index(IndexSpec::edge_equality(LABEL, KEY))
        }
    };
    let unique = |create: bool| {
        if create {
            traversal::g().create_index_if_not_exists(IndexSpec::edge_unique_equality(LABEL, KEY))
        } else {
            traversal::g().drop_index(IndexSpec::edge_unique_equality(LABEL, KEY))
        }
    };
    let assert_conflict = |result: Result<String, HelixDbError>| {
        assert!(
            matches!(result, Err(HelixDbError::IndexDefinitionConflict { .. })),
            "{result:?}"
        );
    };

    let operation = ddl(&db, plain(true)).await.unwrap();
    assert_eq!(finished(&db, &operation).await, "succeeded");
    let first = add(&db, a, b, "evt-1").await.unwrap();
    let duplicate = add(&db, b, a, "evt-1").await.unwrap();
    assert_conflict(ddl(&db, unique(true)).await);

    let operation = ddl(&db, plain(false)).await.unwrap();
    assert_eq!(finished(&db, &operation).await, "succeeded");
    write(&db, traversal::g().e(EdgeRef::id(duplicate)).drop())
        .await
        .unwrap();
    let operation = ddl(&db, unique(true)).await.unwrap();
    assert_eq!(finished(&db, &operation).await, "succeeded");
    assert_violation(add(&db, b, a, "evt-1").await);
    assert_conflict(ddl(&db, plain(true)).await);
    assert_eq!(
        keys(&db).await,
        BTreeMap::from([("evt-1".to_owned(), vec![first])])
    );

    let operation = ddl(&db, unique(false)).await.unwrap();
    assert_eq!(finished(&db, &operation).await, "succeeded");
    let operation = ddl(&db, plain(true)).await.unwrap();
    assert_eq!(finished(&db, &operation).await, "succeeded");
    add(&db, b, a, "evt-1").await.unwrap();
    assert_eq!(keys(&db).await["evt-1"].len(), 2);
    assert_conflict(ddl(&db, unique(true)).await);
}

/// A Cypher statement whose relationship takes a held key fails as a whole:
/// neither the endpoint nodes it creates nor any other relationship in it
/// commit.
#[tokio::test]
async fn a_cypher_create_with_a_taken_key_rolls_back_the_whole_statement() {
    let db = unique_db("unique-edge-cypher-rollback").await;
    cypher(
        &db,
        "CREATE (:Account)-[:PAID {eventId: 'evt-1'}]->(:Account)",
    )
    .await
    .unwrap();
    let accounts = || async {
        db.query(QueryRequest::read(
            batch::read_batch()
                .var_as("count", traversal::g().n_with_label("Account").count())
                .returning(["count"]),
        ))
        .await
        .unwrap()["count"]
            .as_u64()
            .unwrap()
    };
    assert_eq!(accounts().await, 2);
    for statement in [
        "CREATE (:Account)-[:PAID {eventId: 'evt-2'}]->(:Account)-[:PAID {eventId: 'evt-1'}]->(:Account)",
        "CREATE (:Account)-[:PAID {eventId: 'evt-3'}]->(:Account), (:Account)-[:PAID {eventId: 'evt-3'}]->(:Account)",
        "MATCH (a:Account) CREATE (a)-[:PAID {eventId: 'evt-4'}]->(:Account)",
    ] {
        let result = cypher(&db, statement).await;
        assert!(
            matches!(
                result,
                Err(db::cypher::Error::Storage(
                    HelixDbError::UniqueConstraintViolation {
                        element: ElementKind::Edge,
                        ..
                    }
                ))
            ),
            "{statement}: {result:?}"
        );
        assert_eq!(accounts().await, 2, "{statement}");
        assert_eq!(
            keys(&db).await.keys().map(String::as_str).collect::<Vec<_>>(),
            vec!["evt-1"],
            "{statement}"
        );
    }
}

/// Values a unique index cannot hold fail the write with the edge's ID, and
/// null or NaN keys are never claimed.
#[tokio::test]
async fn unsupported_keys_fail_and_null_keys_are_never_claimed() {
    let db = unique_db("unique-edge-value-types").await;
    let (a, b) = (node(&db).await, node(&db).await);
    let add_value = |value: PropertyValue| {
        db.query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "edge",
                    traversal::g().n(NodeRef::id(a)).add_e(
                        LABEL,
                        NodeRef::id(b),
                        vec![(KEY, PropertyInput::from(value))],
                    ),
                )
                .returning(Vec::<String>::new()),
        ))
    };
    for unsupported in [
        PropertyValue::Array(vec![PropertyValue::from("evt-1")]),
        PropertyValue::Object(BTreeMap::from([(
            "id".to_owned(),
            PropertyValue::from("evt-1"),
        )])),
    ] {
        let result = add_value(unsupported.clone()).await;
        assert!(
            matches!(
                &result,
                Err(HelixDbError::UnsupportedUniqueIndexValueType {
                    element: ElementKind::Edge,
                    label,
                    property,
                    ..
                }) if label == LABEL && property == KEY
            ),
            "{unsupported:?}: {result:?}"
        );
        let message = result.unwrap_err().to_string();
        assert!(message.contains(" on edge "), "{message}");
    }
    assert_eq!(edge_count(&db).await, 0);
    for _ in 0..2 {
        add_value(PropertyValue::Null).await.unwrap();
        add_value(PropertyValue::F64(f64::NAN)).await.unwrap();
    }
    assert_eq!(edge_count(&db).await, 4);
    // An edge moving onto an unsupported value keeps its old row and key.
    let held = add(&db, a, b, "evt-1").await.unwrap();
    let moved = write(
        &db,
        traversal::g()
            .e(EdgeRef::id(held))
            .set_property(KEY, PropertyValue::Array(vec![PropertyValue::I64(1)])),
    )
    .await;
    assert!(
        matches!(
            moved,
            Err(HelixDbError::UnsupportedUniqueIndexValueType {
                element: ElementKind::Edge,
                ..
            })
        ),
        "{moved:?}"
    );
    assert_eq!(
        keys(&db).await,
        BTreeMap::from([("evt-1".to_owned(), vec![held])])
    );
    assert_violation(add(&db, b, a, "evt-1").await);
}

/// Claims survive a writer that dies without closing. The tail of writes
/// acknowledged before their WAL upload is lost whole, or uploaded whole,
/// before the crash. Either way, once a newer writer opens the store every
/// key a live edge holds still rejects a duplicate (no lost claim) and every
/// key no live edge holds is free (no phantom claim).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn claims_survive_a_crash_without_lost_or_phantom_keys() {
    for tail_lost in [true, false] {
        let store = Arc::new(GatedWalStore::default());
        let writer = || async {
            Arc::new(
                HelixDB::open_with_object_store("unique-edge-crash", Arc::clone(&store) as _)
                    .await
                    .unwrap(),
            )
        };
        let crashed = writer().await;
        let operation = create_unique_index(&crashed).await;
        assert_eq!(finished(&crashed, &operation).await, "succeeded");
        let (a, b, c) = (
            node(&crashed).await,
            node(&crashed).await,
            node(&crashed).await,
        );
        let kept = add(&crashed, a, b, "kept").await.unwrap();
        let moved = add(&crashed, a, b, "moved-from").await.unwrap();
        set_key(&crashed, moved, "moved-to").await.unwrap();
        let cleared = add(&crashed, b, a, "cleared").await.unwrap();
        write(
            &crashed,
            traversal::g().e(EdgeRef::id(cleared)).remove_property(KEY),
        )
        .await
        .unwrap();
        let deleted = add(&crashed, b, a, "deleted").await.unwrap();
        write(&crashed, traversal::g().e(EdgeRef::id(deleted)).drop())
            .await
            .unwrap();
        add(&crashed, c, a, "orphaned").await.unwrap();
        crashed
            .query(QueryRequest::write(
                batch::write_batch()
                    .var_as("gone", traversal::g().n(NodeRef::id(c)).drop())
                    .returning(Vec::<String>::new()),
            ))
            .await
            .unwrap();

        // The tail claims "tail" and "moved-tail" and releases "moved-to" and
        // "kept" without waiting for its upload.
        store.hold();
        let applied = HelixQueryService::new(Arc::clone(&crashed));
        let tail_write = |request| {
            tokio::time::timeout(
                Duration::from_secs(30),
                applied.execute_query_with_mode(request, QueryMode::ExecuteWithoutDurableWait),
            )
        };
        let response = tail_write(QueryRequest::write(
            batch::write_batch()
                .var_as("edge", add_edge(b, a, Some("tail")))
                .returning(["edge"]),
        ))
        .await
        .expect("an applied write does not wait for its upload")
        .unwrap();
        let created: serde_json::Value = serde_json::from_slice(response.json_bytes()).unwrap();
        let tail = created["edge"][0].as_u64().unwrap();
        for statement in [
            traversal::g()
                .e(EdgeRef::id(moved))
                .set_property(KEY, "moved-tail"),
            traversal::g().e(EdgeRef::id(kept)).drop(),
        ] {
            tail_write(QueryRequest::write(
                batch::write_batch()
                    .var_as("written", statement)
                    .returning(Vec::<String>::new()),
            ))
            .await
            .expect("an applied write does not wait for its upload")
            .unwrap();
        }
        drop(applied);
        if tail_lost {
            // Every upload the crashed writer holds fails, as a crash loses
            // it. The forced flush fails only once the writer's WAL upload
            // failed, which stops its WAL writer, so nothing it held can land
            // once the store recovers for the next writer.
            store.fail();
            tokio::time::timeout(Duration::from_secs(30), crashed.flush_writer())
                .await
                .expect("a failed upload ends the flush")
                .expect_err("the tail never reaches storage");
            store.recover();
        } else {
            store.release();
            crashed.flush_writer().await.unwrap();
        }
        let db = writer().await;
        drop(crashed);

        let owners = keys(&db).await;
        let expected = if tail_lost {
            BTreeMap::from([
                ("kept".to_owned(), vec![kept]),
                ("moved-to".to_owned(), vec![moved]),
            ])
        } else {
            BTreeMap::from([
                ("moved-tail".to_owned(), vec![moved]),
                ("tail".to_owned(), vec![tail]),
            ])
        };
        assert_eq!(owners, expected, "tail lost: {tail_lost}");
        for (key, owner) in &owners {
            let duplicate = add(&db, a, b, key).await;
            assert!(
                matches!(
                    duplicate,
                    Err(HelixDbError::UniqueConstraintViolation {
                        element: ElementKind::Edge,
                        existing_id,
                        ..
                    }) if vec![existing_id] == *owner
                ),
                "tail lost: {tail_lost}: {key} lost its claim: {duplicate:?}"
            );
        }
        for key in [
            "kept",
            "moved-from",
            "moved-to",
            "moved-tail",
            "cleared",
            "deleted",
            "orphaned",
            "tail",
        ]
        .into_iter()
        .filter(|key| !owners.contains_key(*key))
        {
            add(&db, a, b, key).await.unwrap_or_else(|error| {
                panic!("tail lost: {tail_lost}: {key} kept a phantom claim: {error}")
            });
        }
        assert_unique(&keys(&db).await);
        db.close().await.unwrap();
    }
}
