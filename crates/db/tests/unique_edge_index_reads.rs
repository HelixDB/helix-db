//! Reads filtered by a unique edge key are planned as verified owner reads of
//! the unique edge index, and return exactly the edges the label scan would.
use std::sync::Arc;
use std::time::Duration;

use db::{HelixDB, HelixDbSource};
use helix_ast::expr::Predicate;
use helix_ast::graph::NodeRef;
use helix_ast::index::IndexSpec;
use helix_ast::query::{QueryRequest, QueryValue};
use helix_ast::value::{PropertyInput, PropertyValue};
use helix_ast::{batch, traversal};
use helix_planner::{context, exec};
use serde_json::json;

const LABEL: &str = "PAID";
const KEY: &str = "eventId";

async fn unique_db(name: &str) -> Arc<HelixDB> {
    let db = Arc::new(
        HelixDB::open(HelixDbSource::InMemory {
            database: name.to_owned(),
        })
        .await
        .unwrap(),
    );
    let receipt = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "operation",
                    traversal::g()
                        .create_index_if_not_exists(IndexSpec::edge_unique_equality(LABEL, KEY)),
                )
                .returning(["operation"]),
        ))
        .await
        .unwrap();
    let operation = receipt["operation"]["operation_id"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let status = db
                .query(QueryRequest::read(
                    batch::read_batch()
                        .var_as("status", traversal::g().get_index_operation(operation))
                        .returning(["status"]),
                ))
                .await
                .unwrap();
            match status["status"]["status"].as_str() {
                Some("succeeded") => break,
                Some("queued" | "running") => tokio::time::sleep(Duration::from_millis(5)).await,
                state => panic!("index operation reached {state:?}"),
            }
        }
    })
    .await
    .expect("index activates");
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

async fn add(db: &HelixDB, from: u64, to: u64, key: Option<&str>) -> u64 {
    let created = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as("edge", add_edge(from, to, key))
                .returning(["edge"]),
        ))
        .await
        .unwrap();
    created["edge"][0].as_u64().unwrap()
}

fn ids(value: &serde_json::Value) -> Vec<u64> {
    let mut ids = value
        .as_array()
        .unwrap()
        .iter()
        .map(|id| id.as_u64().unwrap())
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids
}

/// Every executable edge access of `batch` planned against `db`'s catalog.
fn edge_accesses(
    db: &HelixDB,
    batch: &batch::ReadBatch,
    params: context::ParamBindings,
) -> Vec<exec::ExecEdgeAccessPlan> {
    let plan = helix_planner::planning::plan_read_batch(batch, &db.planner_context(params))
        .expect("read plans");
    plan.steps()
        .iter()
        .filter_map(|step| {
            let exec::ExecOp::Access { plan } = &step.op else {
                return None;
            };
            let access = match plan.as_ref() {
                exec::ExecAccessPlan::Limited(limited) => limited.source(),
                access @ (exec::ExecAccessPlan::Node(_) | exec::ExecAccessPlan::Edge(_)) => access,
            };
            let exec::ExecAccessPlan::Edge(edge) = access else {
                return None;
            };
            Some(edge.clone())
        })
        .collect()
}

fn read(predicate: Predicate) -> batch::ReadBatch {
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
        .returning(["ids", "count"])
}

#[tokio::test]
async fn unique_key_reads_use_verified_owner_reads_and_return_exactly_their_edges() {
    let db = unique_db("unique-edge-read-path").await;
    let (a, b, c) = (node(&db).await, node(&db).await, node(&db).await);
    let first = add(&db, a, b, Some("evt-1")).await;
    // A parallel edge between the same endpoints with another key.
    let second = add(&db, a, b, Some("evt-2")).await;
    let third = add(&db, c, a, Some("evt-3")).await;
    let unkeyed = add(&db, b, c, None).await;

    // A literal key reads one verified owner; a list reads one owner batch.
    assert!(matches!(
        edge_accesses(
            &db,
            &read(Predicate::eq(KEY, "evt-1")),
            context::ParamBindings::default()
        )
        .as_slice(),
        [exec::ExecEdgeAccessPlan::Unique { .. }]
    ));
    let listed = edge_accesses(
        &db,
        &read(Predicate::is_in(
            KEY,
            PropertyValue::StringArray(vec!["evt-1".into(), "evt-3".into()]),
        )),
        context::ParamBindings::default(),
    );
    assert!(
        listed.iter().all(|access| matches!(
            access,
            exec::ExecEdgeAccessPlan::SecondarySet {
                set: exec::ExecEdgeSecondarySetPlan::UniqueUnion { .. }
            }
        )) && !listed.is_empty(),
        "{listed:?}"
    );

    for (predicate, expected) in [
        (Predicate::eq(KEY, "evt-1"), vec![first]),
        (Predicate::eq(KEY, "evt-2"), vec![second]),
        (Predicate::eq(KEY, "missing"), vec![]),
        (
            Predicate::is_in(
                KEY,
                PropertyValue::StringArray(vec!["evt-1".into(), "evt-3".into()]),
            ),
            vec![first, third],
        ),
        (
            Predicate::is_in(
                KEY,
                PropertyValue::StringArray(vec!["evt-2".into(), "missing".into(), "evt-2".into()]),
            ),
            vec![second],
        ),
        // Null is never claimed: it matches the edges without the key.
        (Predicate::eq(KEY, PropertyValue::Null), vec![unkeyed]),
        (
            Predicate::is_in(
                KEY,
                PropertyValue::Array(vec![PropertyValue::from("evt-3"), PropertyValue::Null]),
            ),
            vec![third, unkeyed],
        ),
        // A residual runs on the key's owner only.
        (
            Predicate::and(vec![
                Predicate::eq(KEY, "evt-1"),
                Predicate::eq("$label", LABEL),
            ]),
            vec![first],
        ),
    ] {
        let response = db.query(QueryRequest::read(read(predicate.clone()))).await;
        let response = response.unwrap_or_else(|error| panic!("{predicate:?}: {error:?}"));
        assert_eq!(ids(&response["ids"]), expected, "{predicate:?}");
        assert_eq!(
            response["count"].as_u64(),
            Some(expected.len() as u64),
            "{predicate:?}"
        );
    }

    // A late-bound key and key list read the same edges.
    for (value, expected) in [
        (QueryValue::String("evt-3".into()), vec![third]),
        (QueryValue::String("missing".into()), vec![]),
        (QueryValue::Null, vec![unkeyed]),
    ] {
        let response = db
            .query(
                QueryRequest::read(read(Predicate::eq_param(KEY, "event")))
                    .with_parameter_value("event", value.clone()),
            )
            .await
            .unwrap();
        assert_eq!(ids(&response["ids"]), expected, "{value:?}");
    }
    let response = db
        .query(
            QueryRequest::read(read(Predicate::is_in_param(KEY, "events"))).with_parameter_value(
                "events",
                QueryValue::Array(vec![
                    QueryValue::String("evt-1".into()),
                    QueryValue::String("evt-2".into()),
                    QueryValue::String("missing".into()),
                ]),
            ),
        )
        .await
        .unwrap();
    assert_eq!(ids(&response["ids"]), vec![first, second]);
}

/// Writes earlier in a batch are visible to unique key reads later in it,
/// including moved and deleted keys.
#[tokio::test]
async fn unique_key_reads_see_earlier_writes_of_their_batch() {
    let db = unique_db("unique-edge-read-visibility").await;
    let (a, b) = (node(&db).await, node(&db).await);
    let first = add(&db, a, b, Some("evt-1")).await;
    let doomed = add(&db, a, b, Some("evt-2")).await;
    let by_key = |key: &str| {
        traversal::g()
            .e_with_label_where(LABEL, Predicate::eq(KEY, key))
            .id()
    };
    let response = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as("added", add_edge(b, a, Some("evt-9")))
                .var_as("found", by_key("evt-9"))
                .var_as(
                    "counted",
                    traversal::g()
                        .e_with_label_where(LABEL, Predicate::eq(KEY, "evt-9"))
                        .count(),
                )
                .var_as(
                    "moved",
                    traversal::g()
                        .e_with_label_where(LABEL, Predicate::eq(KEY, "evt-1"))
                        .set_property(KEY, "evt-10"),
                )
                .var_as("old", by_key("evt-1"))
                .var_as("new", by_key("evt-10"))
                .var_as(
                    "listed",
                    traversal::g()
                        .e_with_label_where(
                            LABEL,
                            Predicate::is_in(
                                KEY,
                                PropertyValue::StringArray(vec!["evt-9".into(), "evt-10".into()]),
                            ),
                        )
                        .id(),
                )
                .var_as(
                    "deleted",
                    traversal::g()
                        .e_with_label_where(LABEL, Predicate::eq(KEY, "evt-2"))
                        .drop(),
                )
                .var_as("gone", by_key("evt-2"))
                .returning(["added", "found", "counted", "old", "new", "listed", "gone"]),
        ))
        .await
        .unwrap();
    let added = response["added"][0].as_u64().unwrap();
    assert_eq!(ids(&response["found"]), vec![added]);
    assert_eq!(response["counted"], json!(1));
    assert_eq!(ids(&response["old"]), Vec::<u64>::new());
    assert_eq!(ids(&response["new"]), vec![first]);
    let mut listed = vec![first, added];
    listed.sort_unstable();
    assert_eq!(ids(&response["listed"]), listed);
    assert_eq!(ids(&response["gone"]), Vec::<u64>::new());

    // The committed state agrees, and the deleted edge's key is free.
    for (key, expected) in [
        ("evt-9", vec![added]),
        ("evt-10", vec![first]),
        ("evt-1", vec![]),
        ("evt-2", vec![]),
    ] {
        let committed = db
            .query(QueryRequest::read(read(Predicate::eq(KEY, key))))
            .await
            .unwrap();
        assert_eq!(ids(&committed["ids"]), expected, "{key}");
    }
    let reused = add(&db, a, b, Some("evt-2")).await;
    assert_ne!(reused, doomed);
}

/// Every unique key read answers exactly like the per-row filter of a
/// database without the index, before and after keys move, clear and go.
#[tokio::test]
async fn unique_key_reads_match_an_unindexed_database() {
    let indexed = unique_db("unique-edge-reads-indexed").await;
    let unindexed = Arc::new(
        HelixDB::open(HelixDbSource::InMemory {
            database: "unique-edge-reads-unindexed".to_owned(),
        })
        .await
        .unwrap(),
    );
    let (indexed, unindexed) = (&*indexed, &*unindexed);
    let write = |request: batch::WriteBatch| async move {
        for db in [indexed, unindexed] {
            db.query(QueryRequest::write(request.clone()))
                .await
                .unwrap_or_else(|error| panic!("{error:?}"));
        }
    };
    let edge = |from: usize, to: usize, label: &str, seq: i64, key: Option<String>| {
        traversal::g().n(NodeRef::var(format!("n{from}"))).add_e(
            label,
            NodeRef::var(format!("n{to}")),
            std::iter::once(("seq", PropertyInput::from(seq)))
                .chain(key.map(|key| (KEY, PropertyInput::from(key))))
                .collect(),
        )
    };
    let nodes = (0..4).fold(batch::write_batch(), |batch, n| {
        batch.var_as(
            &format!("n{n}"),
            traversal::g().add_n("Account", vec![("n", PropertyInput::from(n as i64))]),
        )
    });
    // Keyed edges, parallel edges between the same endpoints, edges without
    // the key, and another label holding the same keys.
    let edges = (0..24).fold(nodes, |batch, seq| {
        let (label, key) = match seq {
            0..16 => (LABEL, Some(format!("evt-{seq}"))),
            16..20 => (LABEL, None),
            _ => ("REFUNDED", Some(format!("evt-{}", seq - 20))),
        };
        batch.var_as(
            &format!("e{seq}"),
            edge(seq % 4, (seq + 1) % 4, label, seq as i64, key),
        )
    });
    write(edges.returning(Vec::<String>::new())).await;

    let strings = |keys: &[&str]| {
        PropertyValue::StringArray(keys.iter().map(|key| (*key).to_owned()).collect())
    };
    let predicates = {
        let mut predicates = (0..18)
            .map(|n| Predicate::eq(KEY, format!("evt-{n}")))
            .collect::<Vec<_>>();
        predicates.extend([
            Predicate::eq(KEY, PropertyValue::Null),
            Predicate::eq(KEY, 3_i64),
            Predicate::is_in(KEY, strings(&["evt-1", "evt-15", "evt-99", "evt-1"])),
            Predicate::is_in(
                KEY,
                PropertyValue::StringArray((0..70).map(|n| format!("evt-{n}")).collect()),
            ),
            Predicate::is_in(
                KEY,
                PropertyValue::Array(vec![PropertyValue::from("evt-2"), PropertyValue::Null]),
            ),
            Predicate::and(vec![
                Predicate::eq(KEY, "evt-5"),
                Predicate::lt("seq", 3_i64),
            ]),
            Predicate::and(vec![
                Predicate::is_in(KEY, strings(&["evt-1", "evt-2", "evt-9"])),
                Predicate::gt("seq", 1_i64),
            ]),
            Predicate::or(vec![
                Predicate::eq(KEY, "evt-4"),
                Predicate::eq(KEY, "evt-7"),
            ]),
            Predicate::or(vec![
                Predicate::eq(KEY, "evt-4"),
                Predicate::eq("seq", 17_i64),
            ]),
            Predicate::not(Predicate::eq(KEY, "evt-4")),
        ]);
        predicates
    };
    let predicates = &predicates;
    let check = |stage: &'static str| async move {
        for predicate in predicates {
            let request = || {
                QueryRequest::read(
                    batch::read_batch()
                        .var_as(
                            "seq",
                            traversal::g()
                                .e_with_label_where(LABEL, predicate.clone())
                                .values(vec!["seq"]),
                        )
                        .var_as(
                            "count",
                            traversal::g()
                                .e_with_label_where(LABEL, predicate.clone())
                                .count(),
                        )
                        .returning(["seq", "count"]),
                )
            };
            let sorted = |response: &serde_json::Value| {
                let mut seq = response["seq"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|row| row["seq"].as_i64().unwrap_or_else(|| row.as_i64().unwrap()))
                    .collect::<Vec<_>>();
                seq.sort_unstable();
                (seq, response["count"].clone())
            };
            let expected = sorted(&unindexed.query(request()).await.unwrap());
            let actual = sorted(&indexed.query(request()).await.unwrap());
            assert_eq!(actual, expected, "{stage}: {predicate:?}");
        }
    };
    check("initial").await;

    let by_key = |key: &str| traversal::g().e_with_label_where(LABEL, Predicate::eq(KEY, key));
    write(
        batch::write_batch()
            .var_as("moved", by_key("evt-3").set_property(KEY, "evt-17"))
            .var_as("cleared", by_key("evt-4").remove_property(KEY))
            .var_as(
                "nulled",
                by_key("evt-6").set_property(KEY, PropertyValue::Null),
            )
            .var_as("dropped", by_key("evt-5").drop())
            .var_as(
                "keyed",
                traversal::g()
                    .e_with_label_where(LABEL, Predicate::eq("seq", 16_i64))
                    .set_property(KEY, "evt-4"),
            )
            .var_as(
                "orphaned",
                traversal::g()
                    .n_with_label_where("Account", Predicate::eq("n", 3_i64))
                    .drop(),
            )
            .returning(Vec::<String>::new()),
    )
    .await;
    check("after moves, clears and deletes").await;
}

/// Cypher relationship property patterns return exactly the keyed edge.
#[tokio::test]
async fn cypher_relationship_patterns_on_a_unique_key_return_its_edge() {
    let db = unique_db("unique-edge-cypher-read").await;
    let (a, b) = (node(&db).await, node(&db).await);
    let first = add(&db, a, b, Some("evt-1")).await;
    add(&db, a, b, Some("evt-2")).await;
    add(&db, b, a, None).await;
    for (query, value) in [
        (
            "MATCH ()-[r:PAID {eventId: $event}]->() RETURN id(r)",
            Some("evt-1"),
        ),
        (
            "MATCH ()-[r:PAID {eventId: 'evt-1'}]->() RETURN id(r)",
            None,
        ),
        (
            "MATCH (x)-[r:PAID]->(y) WHERE r.eventId = $event RETURN id(r)",
            Some("evt-1"),
        ),
    ] {
        let mut request = db::cypher::Request::new(query);
        if let Some(value) = value {
            request
                .parameters
                .insert("event".into(), QueryValue::String(value.into()));
        }
        let response = db
            .cypher(request)
            .await
            .unwrap_or_else(|error| panic!("{query}: {error:?}"));
        assert_eq!(response.rows, vec![vec![json!(first)]], "{query}");
    }
    let missing = db
        .cypher(db::cypher::Request::new(
            "MATCH ()-[r:PAID {eventId: 'missing'}]->() RETURN count(r)",
        ))
        .await
        .unwrap();
    assert_eq!(missing.rows, vec![vec![json!(0)]]);
}
