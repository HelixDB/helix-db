//! End-to-end dynamic DDL tests for text index analyzer selection.

use helix_ast::error_code::QueryErrorCode;
use helix_ast::index::{IndexSpec, TextAnalyzerKind};
use helix_ast::{batch, query, traversal, value};

use crate::{HelixDB, HelixDbSource, ProcessLocalDatabaseToken};

async fn open_db(name: &str) -> HelixDB {
    let token = ProcessLocalDatabaseToken::new(name).unwrap();
    HelixDB::open(HelixDbSource::InMemoryToken { token })
        .await
        .expect("writer opens")
}

async fn run_write_retrying_conflicts(
    db: &HelixDB,
    batch: batch::WriteBatch,
) -> crate::Result<serde_json::Value> {
    let request = query::QueryRequest::write(batch);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        match db.query(request.clone()).await {
            Err(error)
                if error.is_transaction_conflict() && std::time::Instant::now() < deadline =>
            {
                tokio::task::yield_now().await;
            }
            outcome => return outcome,
        }
    }
}

async fn wait_until_operation_done(db: &HelixDB, operation_id: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let status = db
            .query(query::QueryRequest::read(
                batch::read_batch()
                    .var_as("op", traversal::g().get_index_operation(operation_id))
                    .returning(["op"]),
            ))
            .await
            .expect("index operation status reads");
        let state = status["op"]["status"].as_str().unwrap_or_default();
        if state == "succeeded" {
            return;
        }
        assert!(
            state != "failed" && state != "aborted",
            "index operation {operation_id} terminated unexpectedly: {status}"
        );
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for index operation {operation_id}: {status}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

async fn create_text_index_and_wait(db: &HelixDB, spec: IndexSpec) {
    let response = run_write_retrying_conflicts(
        db,
        batch::write_batch()
            .var_as("receipt", traversal::g().create_index_if_not_exists(spec))
            .returning(["receipt"]),
    )
    .await
    .expect("create text index succeeds");
    if let Some(operation_id) = response["receipt"]["operation_id"].as_str() {
        wait_until_operation_done(db, operation_id).await;
    }
}

async fn drop_text_index_and_wait(db: &HelixDB, spec: IndexSpec) {
    let response = run_write_retrying_conflicts(
        db,
        batch::write_batch()
            .var_as("receipt", traversal::g().drop_index(spec))
            .returning(["receipt"]),
    )
    .await
    .expect("drop text index succeeds");
    if let Some(operation_id) = response["receipt"]["operation_id"].as_str() {
        wait_until_operation_done(db, operation_id).await;
    }
}

async fn node_hit_ids(db: &HelixDB, label: &str, property: &str, query_text: &str) -> Vec<u64> {
    let response = db
        .query(query::QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "hits",
                    traversal::g().text_search_nodes(label, property, query_text, 20, None),
                )
                .returning(["hits"]),
        ))
        .await
        .expect("node text search succeeds");
    response["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .map(|row| row["$id"].as_u64().expect("node id"))
        .collect()
}

async fn edge_hit_ids(db: &HelixDB, label: &str, property: &str, query_text: &str) -> Vec<u64> {
    let response = db
        .query(query::QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "hits",
                    traversal::g().text_search_edges(label, property, query_text, 20, None),
                )
                .returning(["hits"]),
        ))
        .await
        .expect("edge text search succeeds");
    response["hits"]
        .as_array()
        .expect("hits array")
        .iter()
        .map(|row| row["$id"].as_u64().expect("edge id"))
        .collect()
}

#[tokio::test]
async fn ddl_text_analyzers_support_standard_stemming_and_exact_code_matching() {
    let db = open_db("text-analyzer-ddl-e2e").await;

    let created = db
        .query(query::QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "stem_doc",
                    traversal::g().add_n(
                        "Article",
                        vec![
                            ("plain_body", value::PropertyInput::from("running quickly")),
                            (
                                "stemmed_body",
                                value::PropertyInput::from("running quickly"),
                            ),
                            (
                                "code",
                                value::PropertyInput::from("FOIA-2025-01 release memo"),
                            ),
                        ],
                    ),
                )
                .var_as(
                    "other_code_doc",
                    traversal::g().add_n(
                        "Article",
                        vec![
                            ("plain_body", value::PropertyInput::from("walking slowly")),
                            ("stemmed_body", value::PropertyInput::from("walking slowly")),
                            (
                                "code",
                                value::PropertyInput::from("FOIA-2025-02 draft memo"),
                            ),
                        ],
                    ),
                )
                .returning(["stem_doc", "other_code_doc"]),
        ))
        .await
        .expect("articles insert");
    let first_id = created["stem_doc"][0]["$id"].as_u64().unwrap();
    let second_id = created["other_code_doc"][0]["$id"].as_u64().unwrap();

    let created_edges = db
        .query(query::QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "edge_a",
                    traversal::g().n(first_id).add_e(
                        "REFS",
                        second_id,
                        vec![("ref_code", value::PropertyInput::from("FOIA-2025-01"))],
                    ),
                )
                .var_as(
                    "edge_b",
                    traversal::g().n(second_id).add_e(
                        "REFS",
                        first_id,
                        vec![("ref_code", value::PropertyInput::from("FOIA-2025-02"))],
                    ),
                )
                .returning(["edge_a", "edge_b"]),
        ))
        .await
        .expect("edges insert");
    let edge_a_id = created_edges["edge_a"][0]["$id"].as_u64().unwrap();

    create_text_index_and_wait(
        &db,
        IndexSpec::node_text("Article", "plain_body", None::<&str>),
    )
    .await;
    create_text_index_and_wait(
        &db,
        IndexSpec::node_text_with_analyzer(
            "Article",
            "stemmed_body",
            None::<&str>,
            TextAnalyzerKind::StandardStemEn,
        ),
    )
    .await;
    create_text_index_and_wait(
        &db,
        IndexSpec::node_text_with_analyzer(
            "Article",
            "code",
            None::<&str>,
            TextAnalyzerKind::WhitespaceLowercase,
        ),
    )
    .await;
    create_text_index_and_wait(
        &db,
        IndexSpec::edge_text_with_analyzer(
            "REFS",
            "ref_code",
            None::<&str>,
            TextAnalyzerKind::WhitespaceLowercase,
        ),
    )
    .await;

    assert!(node_hit_ids(&db, "Article", "plain_body", "run")
        .await
        .is_empty());
    assert_eq!(
        node_hit_ids(&db, "Article", "plain_body", "running").await,
        vec![first_id]
    );

    assert_eq!(
        node_hit_ids(&db, "Article", "stemmed_body", "run").await,
        vec![first_id]
    );
    assert_eq!(
        node_hit_ids(&db, "Article", "stemmed_body", "runs").await,
        vec![first_id]
    );

    assert_eq!(
        node_hit_ids(&db, "Article", "code", "FOIA-2025-01").await,
        vec![first_id]
    );
    assert_eq!(
        node_hit_ids(&db, "Article", "code", "foia-2025-01").await,
        vec![first_id]
    );
    assert!(
        node_hit_ids(&db, "Article", "code", "FOIA")
            .await
            .is_empty(),
        "whitespace_lowercase keeps hyphenated codes intact instead of splitting on hyphens"
    );
    assert_eq!(
        edge_hit_ids(&db, "REFS", "ref_code", "foia-2025-01").await,
        vec![edge_a_id]
    );

    let conflict = run_write_retrying_conflicts(
        &db,
        batch::write_batch()
            .var_as(
                "receipt",
                traversal::g().create_text_index_nodes_with_analyzer(
                    "Article",
                    "stemmed_body",
                    None::<&str>,
                    TextAnalyzerKind::WhitespaceLowercase,
                ),
            )
            .returning(["receipt"]),
    )
    .await
    .expect_err("recreating an existing text index with a different analyzer must fail");
    assert_eq!(
        conflict.error_code(),
        QueryErrorCode::IndexDefinitionConflict
    );

    drop_text_index_and_wait(
        &db,
        IndexSpec::node_text("Article", "stemmed_body", None::<&str>),
    )
    .await;

    db.close().await.unwrap();
}
