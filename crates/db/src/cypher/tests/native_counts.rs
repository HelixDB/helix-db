//! Differential checks of counts lowered onto native count programs: the
//! lowered plan, the row-mode reference, the end-to-end Cypher and SQL
//! requests and the equivalent native traversal agree on a graph built to
//! separate their semantics, with and without the indexes that change which
//! native program runs.
use super::*;
use crate::execution::interpreter::Interpreter;
use helix_ast::{batch, expr, index, query, traversal};
use serde_json::json;

/// Whether the selected plan runs native counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lowered {
    Always,
    Never,
    /// Only when an index serves the predicate.
    WhenIndexed,
}

async fn create_index(db: &HelixDB, spec: index::IndexSpec) {
    let receipt = db
        .query(query::QueryRequest::write(
            batch::write_batch()
                .var_as("index", traversal::g().create_index_if_not_exists(spec))
                .returning(["index"]),
        ))
        .await
        .unwrap();
    let operation = receipt["index"]["operation_id"]
        .as_str()
        .unwrap()
        .to_owned();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let status = db
                .query(query::QueryRequest::read(
                    batch::read_batch()
                        .var_as("status", traversal::g().get_index_operation(&operation))
                        .returning(["status"]),
                ))
                .await
                .unwrap();
            match status["status"]["status"].as_str().unwrap() {
                "succeeded" => break,
                "queued" | "running" => tokio::task::yield_now().await,
                other => panic!("index failed: {other}"),
            }
        }
    })
    .await
    .unwrap();
}

/// Users of three regions with integer and float ages, values of every
/// scalar type under one key, a list, missing properties, another label,
/// parallel edges, a self-loop and edges of two types in both directions.
/// `P` edges between `Src`, `Dst` and `Sink` nodes are asymmetric: each label's
/// outgoing and incoming totals differ, so a walk in the wrong direction or
/// from the wrong endpoint changes the count.
async fn seeded(name: &str, indexed: bool) -> HelixDB {
    let source = crate::HelixDbSource::InMemory {
        database: name.into(),
    };
    let config = source
        .embedded_default_config()
        .with_query_telemetry(crate::config::QueryTelemetry::Disabled);
    let db = HelixDB::open_with_config(source, config).await.unwrap();
    if indexed {
        for spec in [
            index::IndexSpec::node_equality("User", "region"),
            index::IndexSpec::node_equality("User", "k"),
            index::IndexSpec::node_unique_equality("User", "email"),
            index::IndexSpec::node_range("User", "age"),
        ] {
            create_index(&db, spec).await;
        }
    }
    for text in [
        "UNWIND range(0, 59) AS i CREATE (:User {i: i, \
           region: CASE i % 3 WHEN 0 THEN 'eu' WHEN 1 THEN 'us' ELSE 'ap' END, \
           age: CASE WHEN i % 10 = 0 THEN toFloat(i) ELSE i END, \
           email: 'u' + toString(i), \
           t: datetime({epochMillis: i * 1000})})",
        "CREATE (:User {k: 1}), (:User {k: 1.0}), (:User {k: '1'}), (:User {k: true}), \
           (:User {k: ['1']}), (:User {region: 'eu', k: 2}), (:User), (:User {region: 'EU'}), \
           (:Other {region: 'eu', age: 5})",
        "MATCH (a:User), (b:User) WHERE b.i = a.i + 1 CREATE (a)-[:FOLLOWS]->(b)",
        "MATCH (a:User {i: 0}), (b:User {i: 1}) CREATE (a)-[:FOLLOWS]->(b)",
        "MATCH (a:User {i: 5}) CREATE (a)-[:FOLLOWS]->(a)",
        "MATCH (a:User {i: 2}), (o:Other) CREATE (a)-[:FOLLOWS]->(o), (o)-[:FOLLOWS]->(a)",
        "MATCH (a:User {i: 3}), (b:User {i: 4}) CREATE (a)-[:LIKES]->(b), (b)-[:LIKES]->(a)",
        // Src: 4 out, 1 in. Dst: 3 in, 2 out. Src to Dst: 3; Dst to Src: 1.
        "CREATE (s1:Src), (s2:Src), (d1:Dst), (d2:Dst), (d3:Dst), (k:Sink), \
           (s1)-[:P]->(d1), (s1)-[:P]->(d2), (s2)-[:P]->(d3), (s1)-[:P]->(k), \
           (d1)-[:P]->(s2), (d2)-[:P]->(k)",
    ] {
        db.cypher(Request::new(text)).await.unwrap();
    }
    db
}

/// Rows of the selected plan or the row-mode reference, through the request
/// boundary's own parameter preparation, and whether native counts ran.
async fn rows(
    db: &HelixDB,
    text: &str,
    parameters: &BTreeMap<String, query::QueryValue>,
    reference: bool,
) -> (Vec<Vec<serde_json::Value>>, bool) {
    let mut request = Request::new(text);
    request.parameters = parameters.clone();
    let PreparedRequest {
        query,
        params,
        values,
        ..
    } = prepare_request(Input::Source(request), Limits::default()).unwrap();
    let plan = if reference {
        r::RowPlan::reference(query, 0).unwrap()
    } else {
        r::plan(query, &db.planner_context(params.clone())).unwrap()
    };
    let lowered = plan.native_counts().is_some();
    let response = Interpreter::new(db, params)
        .execute_rows(&plan, &values, Limits::default())
        .await
        .unwrap_or_else(|error| panic!("{text}: {error}"));
    (response.rows, lowered)
}

async fn native_count(db: &HelixDB, count: traversal::Traversal<traversal::Terminal>) -> i64 {
    db.query(query::QueryRequest::read(
        batch::read_batch().var_as("c", count).returning(["c"]),
    ))
    .await
    .unwrap()["c"]
        .as_i64()
        .unwrap()
}

#[tokio::test]
async fn lowered_counts_match_row_mode_native_and_sql() {
    use query::QueryValue as Q;
    let none = BTreeMap::new();
    let params = |entries: &[(&str, Q)]| {
        entries
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect::<BTreeMap<_, _>>()
    };
    let cases = [
        (
            "MATCH (n:User) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[68]]),
        ),
        (
            "MATCH (n:User) RETURN count(n), count(*), count(DISTINCT n)",
            none.clone(),
            Lowered::Always,
            json!([[68, 68, 68]]),
        ),
        // One native count fills every item's cell, in any later order.
        (
            "MATCH (a:User)-[r:FOLLOWS]->(b) WITH count(r) AS x, count(*) AS y \
             RETURN y + 1 AS next, x, y",
            none.clone(),
            Lowered::Always,
            json!([[63, 62, 62]]),
        ),
        // A counted property differs from the row count: row mode.
        (
            "MATCH (n:User) RETURN count(n.k), count(*)",
            none.clone(),
            Lowered::Never,
            json!([[6, 68]]),
        ),
        (
            "MATCH (n) RETURN count(n)",
            none.clone(),
            Lowered::Always,
            json!([[75]]),
        ),
        (
            "MATCH (n:Missing) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[0]]),
        ),
        (
            "OPTIONAL MATCH (n:Missing) RETURN count(*), count(n)",
            none.clone(),
            Lowered::Never,
            json!([[1, 0]]),
        ),
        // The count row's own SKIP and LIMIT apply in row mode.
        (
            "MATCH (n:User) RETURN count(*) SKIP 1",
            none.clone(),
            Lowered::Never,
            json!([]),
        ),
        (
            "MATCH (n:User) RETURN count(*) SKIP 0",
            none.clone(),
            Lowered::Never,
            json!([[68]]),
        ),
        (
            "MATCH (n:User) RETURN count(*) LIMIT 0",
            none.clone(),
            Lowered::Never,
            json!([]),
        ),
        (
            "MATCH (n:User) WITH count(*) AS c RETURN c * 2 AS doubled",
            none.clone(),
            Lowered::Always,
            json!([[136]]),
        ),
        (
            "MATCH (n:User) WHERE n.region = 'eu' RETURN count(n)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[21]]),
        ),
        (
            "MATCH (n:User {region: 'eu'}) RETURN count(*)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[21]]),
        ),
        (
            "MATCH (n:User) WHERE n.region IN ['eu', null, 'ap'] RETURN count(n)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[41]]),
        ),
        (
            "MATCH (n:User) WHERE n.region IN $regions RETURN count(n)",
            params(&[("regions", Q::Array(vec![Q::String("us".into()), Q::Null]))]),
            Lowered::WhenIndexed,
            json!([[20]]),
        ),
        (
            "MATCH (n:User) WHERE n.region = $region RETURN count(n)",
            params(&[("region", Q::String("us".into()))]),
            Lowered::WhenIndexed,
            json!([[20]]),
        ),
        (
            "MATCH (n:User) WHERE n.region = $region RETURN count(n)",
            params(&[("region", Q::Null)]),
            Lowered::Never,
            json!([[0]]),
        ),
        (
            "MATCH (n:User) WHERE n.k = 1 RETURN count(n)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[2]]),
        ),
        (
            "MATCH (n:User) WHERE n.k = 1.0 RETURN count(n)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[2]]),
        ),
        (
            "MATCH (n:User) WHERE n.k = '1' RETURN count(n)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[1]]),
        ),
        (
            "MATCH (n:User) WHERE n.k = true RETURN count(n)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[1]]),
        ),
        (
            "MATCH (n:User) WHERE n.k IN [1, '1'] RETURN count(n)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[3]]),
        ),
        (
            "MATCH (n:User) WHERE n.age >= 10 AND n.age < 20 RETURN count(n)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[10]]),
        ),
        (
            "MATCH (n:User) WHERE n.age > 50.5 RETURN count(n)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[9]]),
        ),
        (
            "MATCH (n:User) WHERE 20 > n.age RETURN count(n)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[20]]),
        ),
        (
            "MATCH (n:User) WHERE n.email = 'u7' RETURN count(n)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[1]]),
        ),
        (
            "MATCH (n:User) WHERE n.email IN ['u1', 'u2', 'missing'] RETURN count(*)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[2]]),
        ),
        (
            "MATCH (n:User) WHERE n.region STARTS WITH 'e' RETURN count(n)",
            none.clone(),
            Lowered::Never,
            json!([[21]]),
        ),
        (
            "MATCH (n:User) WHERE n.region ENDS WITH 'u' OR n.region CONTAINS 'p' RETURN count(n)",
            none.clone(),
            Lowered::Never,
            json!([[41]]),
        ),
        (
            "MATCH (n:User) WHERE n.region IS NULL RETURN count(n)",
            none.clone(),
            Lowered::Never,
            json!([[6]]),
        ),
        (
            "MATCH (n:User) RETURN count(n.k), count(n.region)",
            none.clone(),
            Lowered::Never,
            json!([[6, 62]]),
        ),
        (
            "MATCH (n:User) WHERE NOT n.region = 'eu' RETURN count(n)",
            none.clone(),
            Lowered::Never,
            json!([[41]]),
        ),
        (
            "MATCH (n:User) WHERE n.region <> 'eu' RETURN count(n)",
            none.clone(),
            Lowered::Never,
            json!([[41]]),
        ),
        (
            "MATCH (n:User) WHERE n.t < $t RETURN count(n)",
            params(&[("t", Q::DateTime(5_000))]),
            Lowered::Never,
            json!([[5]]),
        ),
        (
            "MATCH ()-[r:FOLLOWS]->() RETURN count(r)",
            none.clone(),
            Lowered::Always,
            json!([[63]]),
        ),
        (
            "MATCH (a)-[r]->(b) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[71]]),
        ),
        (
            "MATCH (a:User)-[:FOLLOWS]->(b) RETURN count(b)",
            none.clone(),
            Lowered::Always,
            json!([[62]]),
        ),
        (
            "MATCH (a:User)<-[:FOLLOWS]-(b) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[62]]),
        ),
        (
            "MATCH (a:User)-[:FOLLOWS]->(b:User) RETURN count(b)",
            none.clone(),
            Lowered::Always,
            json!([[61]]),
        ),
        // A property predicate on a constrained far endpoint keeps row mode.
        (
            "MATCH (a:User)-[:FOLLOWS]->(b) WHERE b.region = 'eu' RETURN count(*)",
            none.clone(),
            Lowered::Never,
            json!([[20]]),
        ),
        (
            "MATCH (a:User)-[r:FOLLOWS]->(b) WHERE a.region = 'eu' RETURN count(r)",
            none.clone(),
            Lowered::WhenIndexed,
            json!([[21]]),
        ),
        (
            "MATCH (a)-[:FOLLOWS]->(b:Other) RETURN count(a)",
            none.clone(),
            Lowered::Always,
            json!([[1]]),
        ),
        (
            "MATCH (a:User)-[:FOLLOWS]->(b) RETURN count(b.region)",
            none.clone(),
            Lowered::Never,
            json!([[62]]),
        ),
        (
            "MATCH (a:User)-[]->(b) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[64]]),
        ),
        // A counted property is a residual test even with a range index.
        (
            "MATCH (n:User) RETURN count(*), count(n.age), count(n.k)",
            none.clone(),
            Lowered::Never,
            json!([[68, 60, 6]]),
        ),
        // Native ordering of booleans is not Cypher's. A range index rejects
        // boolean values, so only a residual filter could test this.
        (
            "MATCH (n:User) WHERE n.k >= true RETURN count(n)",
            none.clone(),
            Lowered::Never,
            json!([[1]]),
        ),
        // A repeated endpoint adds no rows; another node multiplies them.
        (
            "MATCH (a:User)-[:FOLLOWS]->(b), (a) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[62]]),
        ),
        (
            "MATCH (a:User)-[:FOLLOWS]->(b), (c:User) RETURN count(*)",
            none.clone(),
            Lowered::Never,
            json!([[4216]]),
        ),
        (
            "MATCH ()-[r:FOLLOWS]->(), (c:User) RETURN count(r)",
            none.clone(),
            Lowered::Never,
            json!([[4284]]),
        ),
        (
            "MATCH (a:User)-[:FOLLOWS]->(b), (c:Missing) RETURN count(*)",
            none.clone(),
            Lowered::Never,
            json!([[0]]),
        ),
        (
            "MATCH (a)-[r:LIKES]->(b), (c) WHERE c.region = 'eu' RETURN count(r)",
            none.clone(),
            Lowered::Never,
            json!([[44]]),
        ),
        // A self-loop pattern binds one node at both ends.
        (
            "MATCH (a:User)-[:FOLLOWS]->(a) RETURN count(*)",
            none.clone(),
            Lowered::Never,
            json!([[1]]),
        ),
        (
            "MATCH (a)-[r]->(a) RETURN count(r)",
            none.clone(),
            Lowered::Never,
            json!([[1]]),
        ),
        // Both endpoints constrained: label-only endpoints lower, in either
        // direction; a property predicate on either keeps row mode.
        (
            "MATCH (a:User)-[:FOLLOWS]->(b:Other) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[1]]),
        ),
        (
            "MATCH (o:Other)-[:FOLLOWS]->(a:User) RETURN count(a)",
            none.clone(),
            Lowered::Always,
            json!([[1]]),
        ),
        (
            "MATCH (a:User)<-[r:FOLLOWS]-(b:User) RETURN count(r)",
            none.clone(),
            Lowered::Always,
            json!([[61]]),
        ),
        (
            "MATCH (a:User)-[:FOLLOWS]->(b:User) WHERE b.email = 'u7' RETURN count(*)",
            none.clone(),
            Lowered::Never,
            json!([[1]]),
        ),
        (
            "MATCH (a:User)<-[:FOLLOWS]-(b:User) WHERE b.email = 'u7' RETURN count(a)",
            none.clone(),
            Lowered::Never,
            json!([[1]]),
        ),
        (
            "MATCH (a:User)-[r:FOLLOWS]->(b:User) WHERE a.region = 'eu' AND b.email = 'u7' \
             RETURN count(r), count(*)",
            none.clone(),
            Lowered::Never,
            json!([[1, 1]]),
        ),
        // Each pattern direction from each anchor: a walk in the wrong
        // direction, or from the wrong endpoint, counts another label's edges.
        (
            "MATCH (a:Src)-[:P]->(b) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[4]]),
        ),
        (
            "MATCH (a:Src)<-[:P]-(b) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[1]]),
        ),
        (
            "MATCH (a)-[:P]->(b:Dst) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[3]]),
        ),
        (
            "MATCH (a)<-[:P]-(b:Dst) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[2]]),
        ),
        (
            "MATCH (a:Src)-[:P]->(b:Dst) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[3]]),
        ),
        (
            "MATCH (a:Src)<-[:P]-(b:Dst) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[1]]),
        ),
        (
            "MATCH (a:Dst)-[:P]->(b:Src) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[1]]),
        ),
        (
            "MATCH (a:Dst)<-[:P]-(b:Src) RETURN count(*)",
            none.clone(),
            Lowered::Always,
            json!([[3]]),
        ),
        // Row mode decides how often an undirected pattern matches a self-loop.
        (
            "MATCH (a:User)-[:FOLLOWS]-(b) RETURN count(*)",
            none.clone(),
            Lowered::Never,
            serde_json::Value::Null,
        ),
        (
            "MATCH (a:User)-[:FOLLOWS]->(b) RETURN count(DISTINCT b)",
            none.clone(),
            Lowered::Never,
            json!([[60]]),
        ),
    ];
    let mut observed = Vec::new();
    for indexed in [false, true] {
        let db = seeded(&format!("native-counts-{indexed}"), indexed).await;
        for (text, parameters, lowered, expected) in &cases {
            let (selected, ran_native) = rows(&db, text, parameters, false).await;
            let (reference, reference_native) = rows(&db, text, parameters, true).await;
            assert!(!reference_native, "the reference never lowers: {text}");
            assert_eq!(selected, reference, "{text}; indexed {indexed}");
            if !expected.is_null() {
                assert_eq!(json!(selected), *expected, "{text}; indexed {indexed}");
            }
            let mut request = Request::new(*text);
            request.parameters = parameters.clone();
            assert_eq!(db.cypher(request).await.unwrap().rows, selected, "{text}");
            let expected_native = match lowered {
                Lowered::Always => true,
                Lowered::Never => false,
                Lowered::WhenIndexed => indexed,
            };
            observed.push((text, indexed, ran_native, expected_native));
        }
        // The native traversal the lowering builds counts the same rows.
        let g = traversal::g;
        let user = || g().n_with_label("User");
        for (count, expected) in [
            (user().count(), 68),
            (
                user().where_(expr::Predicate::eq("region", "eu")).count(),
                21,
            ),
            (user().where_(expr::Predicate::eq("k", 1_i64)).count(), 2),
            (
                user()
                    .where_(expr::Predicate::and(vec![
                        expr::Predicate::gte("age", 10_i64),
                        expr::Predicate::lt("age", 20_i64),
                    ]))
                    .count(),
                10,
            ),
            (g().e_with_label("FOLLOWS").count(), 63),
            (user().out_e(Some("FOLLOWS")).count(), 62),
            (
                user()
                    .out_e(Some("FOLLOWS"))
                    .out_n()
                    .has_label("User")
                    .count(),
                61,
            ),
            (
                user()
                    .out_e(Some("FOLLOWS"))
                    .out_n()
                    .where_(expr::Predicate::eq("region", "eu"))
                    .count(),
                20,
            ),
            // `out` yields each neighbour once per parent: the parallel edge
            // counts once, which is why the lowering walks edges.
            (user().out(Some("FOLLOWS")).count(), 61),
        ] {
            assert_eq!(
                native_count(&db, count).await,
                expected,
                "indexed {indexed}"
            );
        }
        for (text, expected) in [
            ("SELECT count(*) FROM User", 68),
            ("SELECT count(*) FROM User WHERE region = 'eu'", 21),
            ("SELECT count(*) FROM User WHERE region IN ('eu', 'ap')", 41),
            ("SELECT count(*) FROM User WHERE age >= 10 AND age < 20", 10),
            ("SELECT count(*) FROM User WHERE region LIKE 'e%'", 21),
            ("SELECT count(email) FROM User", 60),
            (
                "SELECT count(*) FROM User a JOIN User b ON b.id = a.follows CROSS JOIN User c",
                61 * 68,
            ),
            (
                "SELECT count(*) FROM User a JOIN User b ON b.id = a.follows WHERE b.email = 'u7'",
                1,
            ),
        ] {
            let response = db.sql(sql::request::Request::new(text)).await.unwrap();
            assert_eq!(response.rows, vec![vec![json!(expected)]], "{text}");
        }
        db.close().await.unwrap();
    }
    let mismatched = observed
        .iter()
        .filter(|(_, _, ran, expected)| ran != expected)
        .collect::<Vec<_>>();
    assert!(mismatched.is_empty(), "lowering differs: {mismatched:#?}");
}

#[tokio::test]
async fn lowered_counts_see_their_own_snapshot_and_report_errors() {
    let db = seeded("native-counts-snapshot", true).await;
    // A count in a write statement stays in row mode and sees its own writes.
    let response = db
        .cypher(Request::new(
            "CREATE (:User {region: 'eu'}) WITH 1 AS one MATCH (n:User) RETURN count(*)",
        ))
        .await
        .unwrap();
    assert_eq!(response.rows, vec![vec![json!(69)]]);
    let response = db
        .cypher(Request::new("MATCH (n:User) RETURN count(*)"))
        .await
        .unwrap();
    assert_eq!(response.rows, vec![vec![json!(69)]]);
    // A missing parameter fails before planning, lowered or not.
    let error = db
        .cypher(Request::new(
            "MATCH (n:User) WHERE n.region = $missing RETURN count(*)",
        ))
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Query(error) if error.detail == "missing_parameter"));
    // An expired deadline fails the request before planning. The native
    // program's own deadline checks are tested in the row executor.
    let error = execute(
        &db,
        Request::new("MATCH (n:User) RETURN count(*)"),
        DataScope::LegacyUnscoped,
        crate::query_service::QueryMode::Execute,
        ExecutionControl::from_timeout(std::time::Duration::ZERO),
        Limits::default(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            error,
            Error::Storage(crate::HelixDbError::QueryDeadlineExceeded)
        ),
        "{error:?}"
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn lowered_counts_stay_in_their_tenant_scope() {
    use crate::encoding::keys::scope::TenantId;
    let source = crate::HelixDbSource::InMemory {
        database: "native-counts-tenants".into(),
    };
    let config = source
        .embedded_default_config()
        .with_query_telemetry(crate::config::QueryTelemetry::Disabled);
    let db = HelixDB::open_with_config(source, config).await.unwrap();
    let tenant = DataScope::Tenant(TenantId::from_u128(7));
    let run = |text: &'static str, scope| {
        execute(
            &db,
            Request::new(text),
            scope,
            crate::query_service::QueryMode::Execute,
            ExecutionControl::from_timeout(DEFAULT_TIMEOUT),
            Limits::default(),
        )
    };
    run(
        "UNWIND range(1, 3) AS i CREATE (:User)-[:FOLLOWS]->(:User)",
        DataScope::LegacyUnscoped,
    )
    .await
    .unwrap();
    run(
        "UNWIND range(1, 5) AS i CREATE (:User)-[:FOLLOWS]->(:User)",
        tenant,
    )
    .await
    .unwrap();
    for (scope, users, follows) in [(DataScope::LegacyUnscoped, 6, 3), (tenant, 10, 5)] {
        for (text, expected) in [
            ("MATCH (n:User) RETURN count(*)", users),
            ("MATCH (n) RETURN count(n)", users),
            ("MATCH ()-[r:FOLLOWS]->() RETURN count(r)", follows),
            ("MATCH (n:User)-[:FOLLOWS]->(m) RETURN count(m)", follows),
        ] {
            let response = run(text, scope).await.unwrap();
            assert_eq!(response.rows, vec![vec![json!(expected)]], "{text}");
        }
    }
    db.close().await.unwrap();
}
