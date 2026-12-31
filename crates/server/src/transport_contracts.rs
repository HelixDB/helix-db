use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::{to_bytes, Body};
use axum::http::{Request as HttpRequest, StatusCode};
use axum::routing::post;
use db::encoding::keys::scope::{DataScope, TenantId};
use db::encoding::property::Property as DbProperty;
use db::execution::interpreter::{
    ElementRef, ExecutionResult, ExecutionRow, ExecutionValue, ReturnedValue, RowPath, RowSack,
    RowVirtualProperties,
};
use db::query_service::{
    execute_query_on_scoped, HelixQueryService, QueryMode, QueryResponse, QueryServiceError,
};
use db::{HelixDB, HelixDbSource, ProcessLocalDatabaseToken};
use helix_ast::batch;
use helix_ast::index::IndexSpec;
use helix_ast::query::{QueryRequest, QueryRequestType, QueryValue};
use helix_ast::traversal;
use helix_db_testkit::fixtures::QueryCorpusAdapter;
use helix_db_testkit::transport_corpus::{
    execute_transport_corpus, expected_transport_observations,
};
use helix_db_testkit::{Result as TestkitResult, TestkitError};
use helix_planner::ir::NonEmptyString;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Server};
use tower::ServiceExt;

use crate::grpc;
use crate::grpc::pb::helix_db_server_client::HelixDbServerClient;
use crate::grpc::pb::{HealthRequest, QueryJsonRequest, QueryJsonResponse};
use crate::state::ServerState;
use crate::{http, MAX_QUERY_BODY_BYTES};

struct EmbeddedAdapter {
    db: Arc<HelixDB>,
}

#[async_trait]
impl QueryCorpusAdapter for EmbeddedAdapter {
    async fn execute_query(&mut self, request: QueryRequest) -> TestkitResult<serde_json::Value> {
        self.db
            .query(request)
            .await
            .map_err(|error| TestkitError::Adapter(error.to_string()))
    }

    async fn close(&mut self) -> TestkitResult<()> {
        self.db
            .close()
            .await
            .map_err(|error| TestkitError::Adapter(error.to_string()))
    }
}

struct ServiceAdapter {
    db: Arc<HelixDB>,
    service: HelixQueryService,
}

#[async_trait]
impl QueryCorpusAdapter for ServiceAdapter {
    async fn execute_query(&mut self, request: QueryRequest) -> TestkitResult<serde_json::Value> {
        let response = self
            .service
            .execute_query(request)
            .await
            .map_err(|error| TestkitError::Adapter(error.to_string()))?;
        serde_json::from_slice(response.json_bytes()).map_err(Into::into)
    }

    async fn close(&mut self) -> TestkitResult<()> {
        self.db
            .close()
            .await
            .map_err(|error| TestkitError::Adapter(error.to_string()))
    }
}

struct HttpAdapter {
    db: Arc<HelixDB>,
    router: axum::Router,
}

#[async_trait]
impl QueryCorpusAdapter for HttpAdapter {
    async fn execute_query(&mut self, request: QueryRequest) -> TestkitResult<serde_json::Value> {
        let is_write = request.request_type() == QueryRequestType::Write;
        let body = simd_json::to_vec(&request)
            .map_err(|error| TestkitError::Adapter(error.to_string()))?;
        let request = HttpRequest::post("/v2/query")
            .header("content-type", "application/json")
            .header("x-helix-await-durable", is_write.to_string())
            .body(Body::from(body))
            .map_err(|error| TestkitError::Adapter(error.to_string()))?;
        let response = self
            .router
            .clone()
            .oneshot(request)
            .await
            .map_err(|error| TestkitError::Adapter(error.to_string()))?;
        if response.status() != StatusCode::OK {
            return Err(TestkitError::Adapter(format!(
                "HTTP adapter returned {}",
                response.status()
            )));
        }
        let body = to_bytes(response.into_body(), MAX_QUERY_BODY_BYTES)
            .await
            .map_err(|error| TestkitError::Adapter(error.to_string()))?;
        serde_json::from_slice(&body).map_err(Into::into)
    }

    async fn close(&mut self) -> TestkitResult<()> {
        self.db
            .close()
            .await
            .map_err(|error| TestkitError::Adapter(error.to_string()))
    }
}

struct GrpcAdapter {
    db: Arc<HelixDB>,
    address: std::net::SocketAddr,
    client: HelixDbServerClient<Channel>,
    shutdown: watch::Sender<bool>,
    server: Option<JoinHandle<Result<(), tonic::transport::Error>>>,
}

impl GrpcAdapter {
    async fn start(db: Arc<HelixDB>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let state = ServerState::new(Arc::clone(&db), None, crate::StorageConfig::Memory);
        let (shutdown, mut shutdown_rx) = watch::channel(false);
        let server = tokio::spawn(async move {
            Server::builder()
                .add_service(grpc::server_service(state))
                .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                    while shutdown_rx.changed().await.is_ok() {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                })
                .await
        });
        let client = HelixDbServerClient::connect(format!("http://{address}"))
            .await
            .unwrap();
        Self {
            db,
            address,
            client,
            shutdown,
            server: Some(server),
        }
    }

    async fn raw_query(
        &mut self,
        request: QueryJsonRequest,
    ) -> Result<QueryJsonResponse, tonic::Status> {
        self.client
            .execute_query(request)
            .await
            .map(tonic::Response::into_inner)
    }
}

#[async_trait]
impl QueryCorpusAdapter for GrpcAdapter {
    async fn execute_query(&mut self, request: QueryRequest) -> TestkitResult<serde_json::Value> {
        let is_write = request.request_type() == QueryRequestType::Write;
        let body = simd_json::to_vec(&request)
            .map_err(|error| TestkitError::Adapter(error.to_string()))?;
        let response = self
            .raw_query(QueryJsonRequest {
                body: body.into(),
                warm_only: false,
                require_writer: false,
                await_durable: Some(is_write),
            })
            .await
            .map_err(|error| TestkitError::Adapter(error.to_string()))?;
        serde_json::from_slice(&response.body).map_err(Into::into)
    }

    async fn close(&mut self) -> TestkitResult<()> {
        let _ = self.shutdown.send(true);
        let server = self
            .server
            .take()
            .expect("gRPC adapter server is joined exactly once");
        server
            .await
            .map_err(|error| TestkitError::Adapter(error.to_string()))?
            .map_err(|error| TestkitError::Adapter(error.to_string()))?;
        self.db
            .close()
            .await
            .map_err(|error| TestkitError::Adapter(error.to_string()))
    }
}

async fn fresh_database(name: &str) -> Arc<HelixDB> {
    Arc::new(
        HelixDB::open(HelixDbSource::InMemory {
            database: name.to_string(),
        })
        .await
        .unwrap(),
    )
}

#[test]
fn transport_response_uses_empty_default_planner_diagnostics() {
    let response = QueryResponse::from_execution_result(ExecutionResult {
        last: None,
        variables: BTreeMap::new(),
        returns: BTreeMap::new(),
    })
    .expect("empty execution result converts");

    assert_eq!(response.json_bytes(), b"{}");
    assert!(response.diagnostics().insights.is_empty());
}

#[test]
fn transport_response_preserves_declared_empty_return_shapes() {
    let response = QueryResponse::from_execution_result(ExecutionResult {
        last: None,
        variables: BTreeMap::new(),
        returns: BTreeMap::from([(
            NonEmptyString::new("list").expect("return name is non-empty"),
            ReturnedValue::EmptyList,
        )]),
    })
    .expect("shaped empty execution result converts");

    assert_eq!(response.json_bytes(), br#"{"list":[]}"#);
}

#[test]
fn transport_response_preserves_ranked_public_element_metadata() {
    let row = |current: ElementRef, property: &str, value: f64| ExecutionRow {
        current: Some(current.clone()),
        virtual_properties: RowVirtualProperties::from_one(
            NonEmptyString::new(property).expect("rank property is non-empty"),
            DbProperty::f64("rank", value).value,
        ),
        bindings: BTreeMap::new(),
        binding_virtual_properties: BTreeMap::new(),
        path: RowPath::from_current(current),
        path_visible: false,
        sack: RowSack::empty(),
    };
    let response = QueryResponse::from_execution_result(ExecutionResult {
        last: None,
        variables: BTreeMap::new(),
        returns: BTreeMap::from([
            (
                NonEmptyString::new("distance").expect("return name is non-empty"),
                ReturnedValue::Present(ExecutionValue::Stream(vec![row(
                    ElementRef::Node(7),
                    "$distance",
                    0.25,
                )])),
            ),
            (
                NonEmptyString::new("score").expect("return name is non-empty"),
                ReturnedValue::Present(ExecutionValue::Stream(vec![row(
                    ElementRef::Edge(9),
                    "$score",
                    1.5,
                )])),
            ),
            (
                NonEmptyString::new("rrf").expect("return name is non-empty"),
                ReturnedValue::Present(ExecutionValue::Stream(vec![row(
                    ElementRef::Node(5),
                    "$rrf_score",
                    0.03125,
                )])),
            ),
        ]),
    })
    .expect("ranked execution result converts");

    assert_eq!(
        response.json_bytes(),
        br#"{"distance":[{"$distance":0.25,"$id":7}],"rrf":[{"$id":5,"$rrf_score":0.03125}],"score":[{"$id":9,"$score":1.5}]}"#
    );
}

#[test]
fn vector_input_errors_are_client_failures_but_physical_errors_are_internal() {
    let invalid_inputs = [
        db::error::HelixDbError::InvalidVector(
            db::search::vector::VectorValidationError::DimensionMismatch(
                db::search::vector::VectorDimensionMismatch {
                    expected: 3,
                    actual: 2,
                },
            ),
        ),
        db::error::HelixDbError::InvalidVector(
            db::search::vector::VectorValidationError::NonFiniteComponent { index: 1 },
        ),
        db::error::HelixDbError::InvalidVector(
            db::search::vector::VectorValidationError::ComponentMagnitudeExceeded {
                metric: db::search::vector::VectorDistanceMetric::Euclidean,
                dimension: 3,
                component_index: 1,
                observed_magnitude: 4.0,
                inclusive_maximum: 3.0,
            },
        ),
        db::error::HelixDbError::InvalidVector(
            db::search::vector::VectorValidationError::ZeroNormCosineVector,
        ),
    ];
    for error in invalid_inputs {
        let error = QueryServiceError::Db(error);
        assert_eq!(
            http::service_error_response(error).status(),
            StatusCode::BAD_REQUEST
        );
    }

    let invalid_inputs = [
        db::error::HelixDbError::InvalidVector(
            db::search::vector::VectorValidationError::DimensionMismatch(
                db::search::vector::VectorDimensionMismatch {
                    expected: 3,
                    actual: 2,
                },
            ),
        ),
        db::error::HelixDbError::InvalidVector(
            db::search::vector::VectorValidationError::NonFiniteComponent { index: 1 },
        ),
        db::error::HelixDbError::InvalidVector(
            db::search::vector::VectorValidationError::ComponentMagnitudeExceeded {
                metric: db::search::vector::VectorDistanceMetric::Manhattan,
                dimension: 3,
                component_index: 1,
                observed_magnitude: 4.0,
                inclusive_maximum: 3.0,
            },
        ),
        db::error::HelixDbError::InvalidVector(
            db::search::vector::VectorValidationError::ZeroNormCosineVector,
        ),
    ];
    for error in invalid_inputs {
        assert_eq!(
            grpc::status_from_service_error(QueryServiceError::Db(error)).code(),
            tonic::Code::InvalidArgument
        );
    }

    for error in [
        db::error::HelixDbError::InvalidVectorItem(
            db::search::vector::VectorItemDecodeError::HeaderMismatch,
        ),
        db::error::HelixDbError::InvariantViolation("stored vector is corrupt".to_string()),
    ] {
        assert_eq!(
            http::service_error_response(QueryServiceError::Db(error)).status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }
    for error in [
        db::error::HelixDbError::InvalidVectorItem(
            db::search::vector::VectorItemDecodeError::HeaderMismatch,
        ),
        db::error::HelixDbError::InvariantViolation("stored vector is corrupt".to_string()),
    ] {
        assert_eq!(
            grpc::status_from_service_error(QueryServiceError::Db(error)).code(),
            tonic::Code::Internal
        );
    }
}

/// A query vector or a written vector property that an Active vector index
/// rejects reaches the client with a fixed HTTP status and body and a fixed
/// gRPC status, code metadata and message.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejected_vectors_reach_clients_with_a_fixed_status_code_and_message() {
    use helix_ast::index::VectorDistanceMetric;
    use helix_ast::value::PropertyInput;

    const LABEL: &str = "PinnedVector";
    let db = fresh_database("transport-vector-validation-errors").await;
    for (property, metric) in [
        ("euclidean", VectorDistanceMetric::Euclidean),
        ("cosine", VectorDistanceMetric::Cosine),
        ("manhattan", VectorDistanceMetric::Manhattan),
    ] {
        let receipt = db
            .query(QueryRequest::write(
                batch::write_batch()
                    .var_as(
                        "operation",
                        traversal::g().create_index_if_not_exists(IndexSpec::node_vector(
                            LABEL,
                            property,
                            std::num::NonZeroUsize::new(3).unwrap(),
                            metric,
                            None::<String>,
                        )),
                    )
                    .returning(["operation"]),
            ))
            .await
            .unwrap();
        let operation_id = receipt["operation"]["operation_id"]
            .as_str()
            .expect("an accepted build names its operation")
            .to_owned();
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let status = db
                    .query(QueryRequest::read(
                        batch::read_batch()
                            .var_as(
                                "status",
                                traversal::g().get_index_operation(operation_id.as_str()),
                            )
                            .returning(["status"]),
                    ))
                    .await
                    .unwrap();
                match status["status"]["status"].as_str() {
                    Some("succeeded") => break,
                    Some("queued" | "running") => tokio::task::yield_now().await,
                    state => panic!("{property} build reached {state:?}"),
                }
            }
        })
        .await
        .expect("an empty vector index activates within thirty seconds");
    }

    let search = |property: &str, vector: &[f32]| {
        QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "ids",
                    traversal::g()
                        .vector_search_nodes_with(
                            LABEL,
                            property,
                            PropertyInput::from(vector.to_vec()),
                            1_usize,
                            None,
                        )
                        .id(),
                )
                .returning(["ids"]),
        )
    };
    let search_by_parameter = |property: &str, vector: &[f32]| {
        QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "ids",
                    traversal::g()
                        .vector_search_nodes_with(
                            LABEL,
                            property,
                            PropertyInput::param("query"),
                            1_usize,
                            None,
                        )
                        .id(),
                )
                .returning(["ids"]),
        )
        .with_parameter_value(
            "query",
            QueryValue::Array(vector.iter().copied().map(QueryValue::F32).collect()),
        )
    };
    let insert = |property: &str, vector: &[f32]| {
        QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "id",
                    traversal::g()
                        .add_n(
                            LABEL,
                            vec![(property, PropertyInput::from(vector.to_vec()))],
                        )
                        .id(),
                )
                .returning(["id"]),
        )
    };
    let vectors: [(&str, &str, &[f32], &str, &str); 6] = [
        (
            "dimension mismatch",
            "euclidean",
            &[1.0, 2.0],
            "invalid_vector_dimension",
            "Invalid vector dimension: expected 3, got 2",
        ),
        (
            "not a number",
            "euclidean",
            &[1.0, f32::NAN, 3.0],
            "invalid_vector_component",
            "Invalid vector component at index 1: value must be finite",
        ),
        (
            "infinite",
            "cosine",
            &[1.0, 2.0, f32::NEG_INFINITY],
            "invalid_vector_component",
            "Invalid vector component at index 2: value must be finite",
        ),
        (
            "zero-norm cosine",
            "cosine",
            &[0.0, -0.0, 0.0],
            "zero_norm_cosine_vector",
            "Invalid cosine vector: norm must be non-zero",
        ),
        (
            "Euclidean magnitude",
            "euclidean",
            &[1.0, -1e19, 0.0],
            "vector_component_magnitude_exceeded",
            "Euclidean vector dimension 3 component 1 magnitude 10000000000000000000 exceeds \
             inclusive maximum 3765425700000000000",
        ),
        (
            "Manhattan magnitude",
            "manhattan",
            &[3e37, 0.0, 0.0],
            "vector_component_magnitude_exceeded",
            "Manhattan vector dimension 3 component 0 magnitude \
             30000000000000000000000000000000000000 exceeds inclusive maximum \
             28356862000000000000000000000000000000",
        ),
    ];

    let service = HelixQueryService::new(Arc::clone(&db));
    for (path, request) in [
        ("search", &search as &dyn Fn(&str, &[f32]) -> QueryRequest),
        ("search by parameter", &search_by_parameter),
        ("insert", &insert),
    ] {
        for (case, property, vector, code, message) in vectors {
            // No request carries a non-finite query vector this far: the
            // planner rejects the literal and a parameter cannot be bound.
            if path != "insert" && !vector.iter().all(|value| value.is_finite()) {
                continue;
            }
            let name = format!("{path}: {case}");
            let embedded = db.query(request(property, vector)).await.expect_err(&name);
            assert_eq!(embedded.to_string(), message, "{name}");
            // The transports name the database as the failure's source.
            let message = format!("db error: {message}");

            let error = service
                .execute_query(request(property, vector))
                .await
                .expect_err(&name);
            let response = http::service_error_response(error);
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{name}");
            let body = to_bytes(response.into_body(), MAX_QUERY_BODY_BYTES)
                .await
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
                serde_json::json!({"error": code, "msg": message}),
                "{name}"
            );

            let error = service
                .execute_query(request(property, vector))
                .await
                .expect_err(&name);
            let status = grpc::status_from_service_error(error);
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{name}");
            assert_eq!(
                status.metadata().get("helix-error-code").unwrap(),
                code,
                "{name}"
            );
            assert_eq!(status.message(), message, "{name}");
        }
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn active_text_limits_preserve_the_shared_code_message_and_input_classification() {
    use db::error::{ActiveTextMutationResource, HelixDbError};
    for resource in [
        ActiveTextMutationResource::Entities,
        ActiveTextMutationResource::AnalysisBytes,
        ActiveTextMutationResource::InputBytes,
        ActiveTextMutationResource::OutputOperations,
        ActiveTextMutationResource::OutputBytes,
        ActiveTextMutationResource::SplitBytes,
        ActiveTextMutationResource::RetainedSplitBytes,
        ActiveTextMutationResource::ManifestPageBytes,
        ActiveTextMutationResource::SubstringDocumentBytes,
    ] {
        let error = || {
            QueryServiceError::Db(HelixDbError::ActiveTextMutationLimitExceeded {
                resource,
                observed: 513,
                limit: 512,
            })
        };
        let code = helix_ast::error_code::QueryErrorCode::ActiveTextMutationLimitExceeded.as_str();
        let message = format!("db error: Active text mutation exceeds {resource}: observed 513, limit 512. This is a hard per-document limit; shorten the indexed text.");
        let response = http::service_error_response(error());
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert!(!response.headers().contains_key("retry-after"));
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({"error": code, "msg": message})
        );
        let status = grpc::status_from_service_error(error());
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.metadata().get("helix-error-code").unwrap(), code);
        assert_eq!(status.message(), message);
    }
}

#[test]
fn query_service_control_errors_preserve_public_classification() {
    let deadline = QueryServiceError::Db(db::error::HelixDbError::QueryDeadlineExceeded);
    assert!(deadline.is_deadline_exceeded());
    assert!(!deadline.is_cancelled_by_reader_retirement());
    assert_eq!(
        deadline.error_code(),
        helix_ast::error_code::QueryErrorCode::QueryDeadlineExceeded
    );
    assert_eq!(deadline.index_error_code(), None);
    let deadline: db::error::HelixDbError = deadline.into();
    assert!(matches!(
        deadline,
        db::error::HelixDbError::QueryDeadlineExceeded
    ));

    let cancelled =
        QueryServiceError::Db(db::error::HelixDbError::QueryCancelledByReaderRetirement);
    assert!(cancelled.is_cancelled_by_reader_retirement());
    assert!(!cancelled.is_deadline_exceeded());
    assert_eq!(
        cancelled.error_code(),
        helix_ast::error_code::QueryErrorCode::QueryCancelledByReaderRetirement
    );

    let conflict = QueryServiceError::Db(db::error::HelixDbError::TransactionConflict(
        "retry the transaction".to_string(),
    ));
    assert!(conflict.is_transaction_conflict());
    assert_eq!(
        conflict.error_code(),
        helix_ast::error_code::QueryErrorCode::TransactionConflict
    );

    let invalid = QueryServiceError::InvalidRequest("missing query".to_string());
    assert_eq!(
        invalid.error_code(),
        helix_ast::error_code::QueryErrorCode::InvalidRequest
    );
    assert_eq!(invalid.index_error_code(), None);
    let invalid: db::error::HelixDbError = invalid.into();
    assert!(matches!(invalid, db::error::HelixDbError::Query(_)));
}

#[tokio::test]
async fn fenced_commit_outcome_crosses_http_once_and_is_terminal_to_the_rust_sdk() {
    let object_store = Arc::new(slatedb::object_store::memory::InMemory::new());
    let old_writer = slatedb::Db::builder("server-real-fenced-write-outcome", object_store.clone())
        .with_writer_epoch(NonZeroU64::new(20).unwrap())
        .build()
        .await
        .expect("epoch 20 writer opens");
    let old_transaction = old_writer
        .begin(slatedb::IsolationLevel::Snapshot)
        .expect("old transaction begins before fencing");
    // A raw backend write: the fence contract concerns the backend itself.
    #[allow(clippy::disallowed_methods)]
    old_transaction
        .put(b"business-id", b"exactly-once")
        .expect("old transaction stages a write");
    let new_writer = slatedb::Db::builder("server-real-fenced-write-outcome", object_store)
        .with_writer_epoch(NonZeroU64::new(21).unwrap())
        .build()
        .await
        .expect("epoch 21 writer fences epoch 20");
    let storage_error = old_transaction
        .commit()
        .await
        .expect_err("the old transaction cannot commit after fencing");
    assert_eq!(
        storage_error.kind(),
        slatedb::ErrorKind::Closed(slatedb::CloseReason::Fenced)
    );
    let terminal_error = db::error::HelixDbError::from_storage_commit(storage_error);
    assert!(matches!(
        terminal_error,
        db::error::HelixDbError::WriterFencedCommitOutcomeUnknown
    ));
    new_writer.close().await.expect("new writer closes cleanly");

    let request_count = Arc::new(AtomicUsize::new(0));
    let handler_count = Arc::clone(&request_count);
    let terminal_error = Arc::new(std::sync::Mutex::new(Some(terminal_error)));
    let handler_error = Arc::clone(&terminal_error);
    let router = axum::Router::new().route(
        "/v2/query",
        post(move || {
            let handler_count = Arc::clone(&handler_count);
            let handler_error = Arc::clone(&handler_error);
            async move {
                handler_count.fetch_add(1, Ordering::SeqCst);
                let error = handler_error
                    .lock()
                    .expect("terminal error lock is not poisoned")
                    .take()
                    .expect("the Rust SDK sends exactly one request");
                http::service_error_response(QueryServiceError::Db(error))
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
    });

    let client = helix_db::Client::new(Some(&format!("http://{address}"))).unwrap();
    let error = client
        .query::<serde_json::Value>(QueryRequest::write(batch::write_batch()))
        .send()
        .await
        .expect_err("fenced commit outcome must be terminal");

    assert_eq!(request_count.load(Ordering::SeqCst), 1);
    assert_eq!(error.status_code(), Some(503));
    assert_eq!(
        error.remote_code(),
        Some("writer_fenced_commit_outcome_unknown")
    );
    assert_eq!(error.retryable(), Some(false));
    assert!(!error.is_conflict());
    assert!(!error.is_retryable());

    shutdown_tx.send(()).unwrap();
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn embedded_service_http_and_grpc_match_the_shared_model_corpus() {
    let expected = expected_transport_observations();

    let db = fresh_database("transport-corpus-embedded").await;
    let mut embedded = EmbeddedAdapter { db };
    assert_eq!(
        execute_transport_corpus(&mut embedded).await.unwrap(),
        expected
    );
    embedded.close().await.unwrap();

    let db = fresh_database("transport-corpus-service").await;
    let mut service = ServiceAdapter {
        service: HelixQueryService::new(Arc::clone(&db)),
        db,
    };
    assert_eq!(
        execute_transport_corpus(&mut service).await.unwrap(),
        expected
    );
    service.close().await.unwrap();

    let db = fresh_database("transport-corpus-http").await;
    let mut http = HttpAdapter {
        router: http::router(ServerState::new(
            Arc::clone(&db),
            None,
            crate::StorageConfig::Memory,
        )),
        db,
    };
    assert_eq!(execute_transport_corpus(&mut http).await.unwrap(), expected);
    http.close().await.unwrap();

    let db = fresh_database("transport-corpus-grpc").await;
    let mut grpc = GrpcAdapter::start(db).await;
    assert_eq!(execute_transport_corpus(&mut grpc).await.unwrap(), expected);
    grpc.close().await.unwrap();
}

#[tokio::test]
async fn transports_preserve_nested_values_folded_rows_and_edge_paths() {
    use helix_ast::{graph, value};

    let db = fresh_database("transport-nested-return-values").await;
    let created = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "node",
                    traversal::g().add_n(
                        "Encoded",
                        vec![(
                            "payload",
                            value::PropertyValue::Object(BTreeMap::from([(
                                "nested".to_owned(),
                                value::PropertyValue::Array(vec![
                                    value::PropertyValue::F32Array(vec![0.1_f32, -0.0_f32]),
                                    value::PropertyValue::String("quote\"\\ é".to_owned()),
                                ]),
                            )])),
                        )],
                    ),
                )
                .returning(["node"]),
        ))
        .await
        .unwrap();
    let node_id = created["node"][0]["$id"].as_u64().unwrap();
    db.query(QueryRequest::write(
        batch::write_batch()
            .var_as(
                "edge",
                traversal::g().n(graph::NodeRef::id(node_id)).add_e(
                    "LINKS",
                    graph::NodeRef::id(node_id),
                    Vec::<(String, value::PropertyInput)>::new(),
                ),
            )
            .returning(["edge"]),
    ))
    .await
    .unwrap();
    let edge_ids = db
        .query(QueryRequest::read(
            batch::read_batch()
                .var_as("ids", traversal::g().e_with_label("LINKS").id())
                .returning(["ids"]),
        ))
        .await
        .unwrap();
    let edge_id = edge_ids["ids"][0].as_u64().unwrap();
    let request = QueryRequest::read(
        batch::read_batch()
            .var_as("folded", traversal::g().n_with_label("Encoded").fold())
            .var_as("exists", traversal::g().n_with_label("Encoded").exists())
            .var_as("labels", traversal::g().n_with_label("Encoded").label())
            .var_as(
                "values",
                traversal::g()
                    .n_with_label("Encoded")
                    .values(vec!["payload"]),
            )
            .var_as(
                "edge_paths",
                traversal::g()
                    .n(graph::NodeRef::id(node_id))
                    .out_e(Some("LINKS"))
                    .in_n()
                    .path(),
            )
            .var_as("missing", traversal::g().n(graph::NodeRef::id(u64::MAX)))
            .returning([
                "folded",
                "exists",
                "labels",
                "values",
                "edge_paths",
                "missing",
            ]),
    );
    let expected = serde_json::json!({
        "folded": [{"$id": node_id}],
        "exists": true,
        "labels": ["Encoded"],
        "values": [{"payload": {"nested": [[f64::from(0.1_f32), -0.0_f64], "quote\"\\ é"]}}],
        "edge_paths": [{
            "bindings": {},
            "current": {"node": node_id},
            "path": [{"node": node_id}, {"edge": edge_id}, {"node": node_id}],
        }],
        "missing": [],
    });
    assert_eq!(db.query(request.clone()).await.unwrap(), expected);
    let mut http = HttpAdapter {
        router: http::router(ServerState::new(
            Arc::clone(&db),
            None,
            crate::StorageConfig::Memory,
        )),
        db: Arc::clone(&db),
    };
    assert_eq!(http.execute_query(request.clone()).await.unwrap(), expected);
    let mut grpc = GrpcAdapter::start(db).await;
    assert_eq!(grpc.execute_query(request).await.unwrap(), expected);
    grpc.close().await.unwrap();
}

#[tokio::test]
async fn query_service_scoped_entry_points_execute_the_same_tenant_read() {
    let db = fresh_database("transport-query-service-tenant-scope").await;
    let service = HelixQueryService::new(Arc::clone(&db));
    let scope = DataScope::Tenant(
        TenantId::from_ulid_str("0000000000000000000000000A").expect("valid tenant"),
    );
    let request = QueryRequest::read(
        batch::read_batch()
            .var_as(
                "count",
                traversal::g().n(helix_ast::graph::NodeRef::all()).count(),
            )
            .returning(["count"]),
    );

    let service_response = service
        .execute_query_scoped(request.clone(), scope)
        .await
        .expect("service tenant-scoped read succeeds");
    let direct_response = execute_query_on_scoped(db.as_ref(), request, QueryMode::Execute, scope)
        .await
        .expect("direct tenant-scoped read succeeds");

    assert_eq!(service_response.json_bytes(), direct_response.json_bytes());
    assert_eq!(service_response.json_bytes(), br#"{"count":0}"#);
    db.close().await.unwrap();
}

#[tokio::test]
async fn failure_classes_map_to_the_documented_http_and_grpc_statuses() {
    use db::error::HelixDbError;
    use helix_ast::error_code::QueryFailureClass;
    use helix_planner::error::PlannerError;

    struct Case {
        class: QueryFailureClass,
        error: fn() -> QueryServiceError,
        http_status: StatusCode,
        retryable: Option<bool>,
        grpc_code: tonic::Code,
        code: &'static str,
    }

    let cases = [
        Case {
            class: QueryFailureClass::CommitOutcomeUnknown,
            error: || QueryServiceError::Db(HelixDbError::WriterFencedCommitOutcomeUnknown),
            http_status: StatusCode::SERVICE_UNAVAILABLE,
            retryable: Some(false),
            grpc_code: tonic::Code::Unavailable,
            code: "writer_fenced_commit_outcome_unknown",
        },
        Case {
            class: QueryFailureClass::Conflict,
            error: || QueryServiceError::Db(HelixDbError::TransactionConflict("retry".to_string())),
            http_status: StatusCode::CONFLICT,
            retryable: Some(true),
            grpc_code: tonic::Code::Aborted,
            code: "transaction_conflict",
        },
        // A duplicate unique value answers 409 too, but resending it fails again.
        Case {
            class: QueryFailureClass::StateConflict,
            error: || {
                QueryServiceError::Db(HelixDbError::UniqueConstraintViolation {
                    element: db::error::ElementKind::Node,
                    label: "User".to_string(),
                    property: "email".to_string(),
                    value: "<hashed secondary value>".to_string(),
                    existing_id: 1,
                    attempted_id: 2,
                })
            },
            http_status: StatusCode::CONFLICT,
            retryable: Some(false),
            grpc_code: tonic::Code::FailedPrecondition,
            code: "unique_constraint_violation",
        },
        Case {
            class: QueryFailureClass::Backpressure,
            error: || {
                QueryServiceError::Db(HelixDbError::IndexBackpressure {
                    scope: db::encoding::keys::scope::DataScope::LegacyUnscoped,
                    index_id: 4,
                    resource: db::error::IndexBackpressureResource::PendingMembers,
                    requested: 250_001,
                    limit: 250_000,
                })
            },
            http_status: StatusCode::TOO_MANY_REQUESTS,
            retryable: Some(true),
            grpc_code: tonic::Code::ResourceExhausted,
            code: "index_backpressure",
        },
        // A strong search, in a read request too, is rejected the same way.
        Case {
            class: QueryFailureClass::Backpressure,
            error: || {
                QueryServiceError::Db(HelixDbError::IndexBackpressure {
                    scope: db::encoding::keys::scope::DataScope::LegacyUnscoped,
                    index_id: 4,
                    resource: db::error::IndexBackpressureResource::SuppressedSearchResults,
                    requested: 810,
                    limit: 800,
                })
            },
            http_status: StatusCode::TOO_MANY_REQUESTS,
            retryable: Some(true),
            grpc_code: tonic::Code::ResourceExhausted,
            code: "index_backpressure",
        },
        Case {
            class: QueryFailureClass::InvalidRequest,
            error: || {
                QueryServiceError::Db(HelixDbError::IndexOperationBatchTooLarge {
                    index_id: 4,
                    resource: db::error::IndexOperationBatchResource::OperandBytes,
                    observed: 9 * 1024 * 1024,
                    limit: 8 * 1024 * 1024,
                })
            },
            http_status: StatusCode::BAD_REQUEST,
            retryable: None,
            grpc_code: tonic::Code::InvalidArgument,
            code: "index_operation_batch_too_large",
        },
        // Waiting cannot clear a blocked build's saturation, so it is not
        // retryable backpressure.
        Case {
            class: QueryFailureClass::StateConflict,
            error: || {
                QueryServiceError::Db(HelixDbError::IndexBuildBlocked {
                    scope: db::encoding::keys::scope::DataScope::LegacyUnscoped,
                    index_id: 4,
                    operation_id: "0b6f4c1e-5d0a-4a43-9e57-3f2d1c0b9a87".to_string(),
                    resource: db::error::IndexBackpressureResource::PendingMembers,
                    requested: 250_001,
                    limit: 250_000,
                })
            },
            http_status: StatusCode::CONFLICT,
            retryable: Some(false),
            grpc_code: tonic::Code::FailedPrecondition,
            code: "index_build_blocked",
        },
        Case {
            class: QueryFailureClass::InvalidRequest,
            error: || QueryServiceError::InvalidRequest("bad request".to_string()),
            http_status: StatusCode::BAD_REQUEST,
            retryable: None,
            grpc_code: tonic::Code::InvalidArgument,
            code: "invalid_request",
        },
        Case {
            class: QueryFailureClass::Planning,
            error: || QueryServiceError::Planner(PlannerError::UnsupportedEdgeAllTarget),
            http_status: StatusCode::BAD_REQUEST,
            retryable: None,
            grpc_code: tonic::Code::InvalidArgument,
            code: "unsupported_edge_all_target",
        },
        Case {
            class: QueryFailureClass::Unavailable,
            error: || QueryServiceError::Db(HelixDbError::WriterModeRequired { actual: "reader" }),
            http_status: StatusCode::SERVICE_UNAVAILABLE,
            retryable: None,
            grpc_code: tonic::Code::FailedPrecondition,
            code: "writer_mode_required",
        },
        Case {
            class: QueryFailureClass::NotFound,
            error: || QueryServiceError::Db(HelixDbError::IndexNotFound("documents".to_string())),
            http_status: StatusCode::NOT_FOUND,
            retryable: None,
            grpc_code: tonic::Code::NotFound,
            code: "index_not_found",
        },
        Case {
            class: QueryFailureClass::NotFound,
            error: || QueryServiceError::Db(HelixDbError::NodeNotFound(7)),
            http_status: StatusCode::NOT_FOUND,
            retryable: None,
            grpc_code: tonic::Code::NotFound,
            code: "node_not_found",
        },
        Case {
            class: QueryFailureClass::InvalidRequest,
            error: || {
                QueryServiceError::Db(HelixDbError::UnboundParameter {
                    used_as: db::error::ParameterUse::Value,
                    name: "ids".to_string(),
                })
            },
            http_status: StatusCode::BAD_REQUEST,
            retryable: None,
            grpc_code: tonic::Code::InvalidArgument,
            code: "unbound_parameter",
        },
        Case {
            class: QueryFailureClass::ResourceLimit,
            error: || QueryServiceError::Db(HelixDbError::QueryMemoryLimitExceeded),
            http_status: StatusCode::TOO_MANY_REQUESTS,
            retryable: None,
            grpc_code: tonic::Code::ResourceExhausted,
            code: "query_memory_limit_exceeded",
        },
        Case {
            class: QueryFailureClass::Timeout,
            error: || QueryServiceError::Db(HelixDbError::QueryDeadlineExceeded),
            http_status: StatusCode::REQUEST_TIMEOUT,
            retryable: None,
            grpc_code: tonic::Code::DeadlineExceeded,
            code: "query_deadline_exceeded",
        },
        Case {
            class: QueryFailureClass::InvalidRequest,
            error: || {
                QueryServiceError::Db(HelixDbError::Evaluation(
                    db::error::EvaluationError::OperandType {
                        operand: db::error::EvaluationOperand::ArithmeticLeft,
                        found: "String",
                    },
                ))
            },
            http_status: StatusCode::BAD_REQUEST,
            retryable: None,
            grpc_code: tonic::Code::InvalidArgument,
            code: "type_error",
        },
        Case {
            class: QueryFailureClass::InvalidRequest,
            error: || {
                QueryServiceError::Db(HelixDbError::Evaluation(
                    db::error::EvaluationError::ZeroDivisor {
                        operation: db::error::DivisionOperation::Division,
                    },
                ))
            },
            http_status: StatusCode::BAD_REQUEST,
            retryable: None,
            grpc_code: tonic::Code::InvalidArgument,
            code: "arithmetic_error",
        },
        Case {
            class: QueryFailureClass::Internal,
            error: || QueryServiceError::Db(HelixDbError::Query("execution".to_string())),
            http_status: StatusCode::INTERNAL_SERVER_ERROR,
            retryable: None,
            grpc_code: tonic::Code::Internal,
            code: "invalid_query",
        },
        Case {
            class: QueryFailureClass::Internal,
            error: || {
                QueryServiceError::Serialize(
                    simd_json::from_reader::<_, u8>("not-json".as_bytes())
                        .expect_err("invalid JSON should fail"),
                )
            },
            http_status: StatusCode::INTERNAL_SERVER_ERROR,
            retryable: None,
            grpc_code: tonic::Code::Internal,
            code: "response_serialization_error",
        },
    ];

    for Case {
        class,
        error,
        http_status,
        retryable,
        grpc_code,
        code,
    } in cases
    {
        assert_eq!(error().classify(), class);
        let message = error().to_string();

        let response = http::service_error_response(error());
        assert_eq!(response.status(), http_status, "{class:?}");
        let body = to_bytes(response.into_body(), MAX_QUERY_BODY_BYTES)
            .await
            .unwrap();
        let mut expected_body = serde_json::json!({"error": code, "msg": message});
        if let Some(retryable) = retryable {
            expected_body["retryable"] = serde_json::Value::Bool(retryable);
        }
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            expected_body,
            "{class:?}"
        );

        let status = grpc::status_from_service_error(error());
        assert_eq!(status.code(), grpc_code, "{class:?}");
        assert_eq!(
            status.metadata().get("helix-error-code").unwrap(),
            code,
            "{class:?}"
        );
        assert_eq!(status.message(), message, "{class:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_text_index_preserves_the_public_error_code() {
    use helix_ast::error_code::QueryErrorCode;

    let db = fresh_database("transport-query-service-missing-text-index").await;
    let service = HelixQueryService::new(Arc::clone(&db));
    let request = || {
        QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "matches",
                    traversal::g().text_search_nodes("Document", "body", "needle", 5, None),
                )
                .returning(["matches"]),
        )
    };

    let service_error = service.execute_query(request()).await.unwrap_err();
    assert_eq!(service_error.error_code(), QueryErrorCode::IndexNotFound);
    assert_eq!(service_error.index_error_code(), Some("index_not_found"));
    let expected_message = service_error.to_string();

    let embedded_error = db.query(request()).await.unwrap_err();
    assert!(matches!(
        embedded_error,
        db::error::HelixDbError::Planner(_)
    ));
    assert_eq!(embedded_error.error_code(), QueryErrorCode::IndexNotFound);
    assert_eq!(embedded_error.index_error_code(), Some("index_not_found"));
    assert_eq!(embedded_error.to_string(), expected_message);

    let router = http::router(ServerState::new(
        Arc::clone(&db),
        None,
        crate::StorageConfig::Memory,
    ));
    let response = router
        .oneshot(
            HttpRequest::post("/v2/query")
                .header("content-type", "application/json")
                .body(Body::from(simd_json::to_vec(&request()).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let body = to_bytes(response.into_body(), MAX_QUERY_BODY_BYTES)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({"error": "index_not_found", "msg": expected_message})
    );

    let mut grpc = GrpcAdapter::start(db).await;
    let status = grpc
        .raw_query(QueryJsonRequest {
            body: simd_json::to_vec(&request()).unwrap().into(),
            warm_only: false,
            require_writer: false,
            await_durable: None,
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::NotFound);
    assert_eq!(
        status.metadata().get("helix-error-code").unwrap(),
        "index_not_found"
    );
    assert_eq!(status.message(), expected_message);
    grpc.close().await.unwrap();
}

/// A row whose value does not fit an expression's operator fails the request
/// as the caller's (400 / INVALID_ARGUMENT), not as an internal failure, on
/// both transports; rows before it never mask it, and a write that hits it
/// commits nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runtime_type_and_arithmetic_errors_are_client_errors() {
    use helix_ast::expr::{CompareOp, Expr, Predicate};
    use helix_ast::value::PropertyInput;

    let db = fresh_database("transport-runtime-evaluation-errors").await;
    let poison = |iv: PropertyInput| traversal::g().add_n("Poison", vec![("iv", iv)]);
    let seed = batch::write_batch()
        .var_as("first", poison(PropertyInput::from(1_i64)))
        .var_as("bad", poison(PropertyInput::from("bad")))
        .var_as("third", poison(PropertyInput::from(3_i64)))
        .var_as(
            "missing",
            traversal::g().add_n("Poison", Vec::<(&str, PropertyInput)>::new()),
        );
    db.query(QueryRequest::write(seed.returning(Vec::<String>::new())))
        .await
        .unwrap();

    let count_where = |left: Expr| {
        QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "count",
                    traversal::g()
                        .n_with_label("Poison")
                        .where_(Predicate::compare(left, CompareOp::Gt, Expr::val(-1_i64)))
                        .count(),
                )
                .returning(["count"]),
        )
    };
    let cases = [
        (
            count_where(Expr::prop("iv").add_expr(Expr::val(1_i64))),
            "type_error",
            "Query error: left expression must be numeric, got String",
        ),
        (
            count_where(Expr::prop("iv").modulo(Expr::prop("iv").sub_expr(Expr::val(7_i64)))),
            "type_error",
            "Query error: mod right expression must be i64, got F64",
        ),
        (
            count_where(Expr::prop("iv").modulo(Expr::val(0_i64))),
            "arithmetic_error",
            "Query error: mod expression has a zero divisor",
        ),
        (
            count_where(Expr::prop("iv").div_expr(Expr::val(0_i64))),
            "arithmetic_error",
            "Query error: div expression has a zero divisor",
        ),
        (
            QueryRequest::read(
                batch::read_batch()
                    .var_as(
                        "count",
                        traversal::g()
                            .n_with_label("Poison")
                            .where_(Predicate::is_null("iv"))
                            .where_(Predicate::compare(
                                Expr::prop("iv").add_expr(Expr::val(1_i64)),
                                CompareOp::Gt,
                                Expr::val(-1_i64),
                            ))
                            .count(),
                    )
                    .returning(["count"]),
            ),
            "type_error",
            "Query error: left expression must be numeric, got Null",
        ),
    ];
    let router = http::router(ServerState::new(
        Arc::clone(&db),
        None,
        crate::StorageConfig::Memory,
    ));
    let mut grpc = GrpcAdapter::start(Arc::clone(&db)).await;
    for (request, code, message) in cases {
        // The transports name the database as the failure's source.
        let message = format!("db error: {message}");
        let response = router
            .clone()
            .oneshot(
                HttpRequest::post("/v2/query")
                    .header("content-type", "application/json")
                    .body(Body::from(simd_json::to_vec(&request).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{message}");
        let body = to_bytes(response.into_body(), MAX_QUERY_BODY_BYTES)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({"error": code, "msg": message})
        );

        let status = grpc
            .raw_query(QueryJsonRequest {
                body: simd_json::to_vec(&request).unwrap().into(),
                warm_only: false,
                require_writer: false,
                await_durable: None,
            })
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{message}");
        assert_eq!(status.metadata().get("helix-error-code").unwrap(), code);
        assert_eq!(status.message(), message);
    }

    // A write whose expression fails on one row commits none of its rows.
    let write = QueryRequest::write(
        batch::write_batch()
            .var_as(
                "updated",
                traversal::g()
                    .n_with_label("Poison")
                    .set_property("doubled", Expr::prop("iv").mul_expr(Expr::val(2_i64)))
                    .count(),
            )
            .returning(["updated"]),
    );
    let error = db.query(write).await.unwrap_err();
    assert_eq!(
        error.error_code(),
        helix_ast::error_code::QueryErrorCode::TypeError
    );
    let doubled = db
        .query(QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "doubled",
                    traversal::g()
                        .n_with_label("Poison")
                        .where_(Predicate::is_not_null("doubled"))
                        .count(),
                )
                .returning(["doubled"]),
        ))
        .await
        .unwrap();
    assert_eq!(doubled, serde_json::json!({"doubled": 0}));
    grpc.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_routes_native_and_cypher_rpcs_on_one_service() {
    let db = fresh_database("transport-cypher-grpc").await;
    let mut grpc = GrpcAdapter::start(db).await;
    let cypher = |query: &str| QueryJsonRequest {
        body: serde_json::json!({ "query": query })
            .to_string()
            .into_bytes()
            .into(),
        warm_only: false,
        require_writer: false,
        await_durable: None,
    };
    let body = |response: QueryJsonResponse| {
        serde_json::from_slice::<serde_json::Value>(&response.body).expect("response body is JSON")
    };

    let created = grpc
        .client
        .execute_cypher(cypher("CREATE (n:Routed) RETURN count(n) AS created"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(body(created)["rows"], serde_json::json!([[1]]));
    let plan = grpc
        .client
        .explain_cypher(cypher("MATCH (n:Routed) RETURN n"))
        .await
        .unwrap()
        .into_inner();
    assert!(body(plan)["operators"].is_array());
    let count = QueryRequest::read(
        batch::read_batch()
            .var_as("count", traversal::g().n_with_label("Routed").count())
            .returning(["count"]),
    );
    let native = grpc
        .raw_query(QueryJsonRequest {
            body: simd_json::to_vec(&count).unwrap().into(),
            warm_only: false,
            require_writer: false,
            await_durable: None,
        })
        .await
        .unwrap();
    assert_eq!(body(native)["count"], 1);
    grpc.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_rejects_malformed_and_oversized_queries_then_shuts_down_cleanly() {
    let db = fresh_database("transport-errors-grpc").await;
    let mut grpc = GrpcAdapter::start(db).await;

    let malformed = grpc
        .raw_query(QueryJsonRequest {
            body: b"{".to_vec().into(),
            warm_only: false,
            require_writer: false,
            await_durable: None,
        })
        .await
        .unwrap_err();
    assert_eq!(malformed.code(), tonic::Code::InvalidArgument);
    assert!(malformed.message().starts_with("invalid query JSON:"));
    assert_eq!(
        malformed
            .metadata()
            .get(grpc::HELIX_ERROR_CODE_METADATA)
            .expect("malformed-query status includes an error code")
            .to_str()
            .expect("error codes are ASCII"),
        "invalid_query_json"
    );

    let oversized = grpc
        .raw_query(QueryJsonRequest {
            body: vec![b' '; MAX_QUERY_BODY_BYTES + 1].into(),
            warm_only: false,
            require_writer: false,
            await_durable: None,
        })
        .await
        .unwrap_err();
    assert_eq!(oversized.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        oversized
            .metadata()
            .get(grpc::HELIX_ERROR_CODE_METADATA)
            .expect("oversized-query status includes an error code")
            .to_str()
            .expect("error codes are ASCII"),
        "invalid_request_body"
    );

    grpc.close().await.unwrap();
}

#[tokio::test]
async fn http_rejects_malformed_oversized_and_incompatible_options() {
    let db = fresh_database("transport-errors-http").await;
    let router = http::router(ServerState::new(
        Arc::clone(&db),
        None,
        crate::StorageConfig::Memory,
    ));

    let malformed = router
        .clone()
        .oneshot(
            HttpRequest::post("/v2/query")
                .body(Body::from("{"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(malformed.status(), StatusCode::BAD_REQUEST);
    let malformed_body = to_bytes(malformed.into_body(), 4_096).await.unwrap();
    let malformed_json: serde_json::Value =
        serde_json::from_slice(&malformed_body).expect("malformed-query error is JSON");
    assert_eq!(malformed_json["error"], "invalid_query_json");
    assert!(malformed_json["msg"]
        .as_str()
        .expect("error message is a string")
        .starts_with("invalid query JSON:"));
    assert_eq!(malformed_json.get("code"), None);

    // A deeply nested value under an unknown key is rejected before parsing
    // rather than skipped recursively on the handler's stack.
    let nested = router
        .clone()
        .oneshot(
            HttpRequest::post("/v2/query")
                .body(Body::from(format!("{{\"x\":{}", "[".repeat(100_000))))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(nested.status(), StatusCode::BAD_REQUEST);
    let nested_json: serde_json::Value =
        serde_json::from_slice(&to_bytes(nested.into_body(), 4_096).await.unwrap())
            .expect("nesting error is JSON");
    assert_eq!(nested_json["error"], "invalid_query_json");
    assert!(nested_json["msg"]
        .as_str()
        .expect("error message is a string")
        .contains("nesting"));

    let oversized = router
        .clone()
        .oneshot(
            HttpRequest::post("/v2/query")
                .body(Body::from(vec![b' '; MAX_QUERY_BODY_BYTES + 1]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(oversized.status(), StatusCode::BAD_REQUEST);
    let oversized_body = to_bytes(oversized.into_body(), 4_096).await.unwrap();
    let oversized_json: serde_json::Value =
        serde_json::from_slice(&oversized_body).expect("oversized-query error is JSON");
    assert_eq!(oversized_json["error"], "invalid_request_body");
    assert!(oversized_json["msg"]
        .as_str()
        .expect("error message is a string")
        .starts_with("failed to read request body:"));
    assert_eq!(oversized_json.get("code"), None);

    let write = QueryRequest::write(batch::write_batch());
    let incompatible = router
        .oneshot(
            HttpRequest::post("/v2/query")
                .header("x-helix-warm", "true")
                .body(Body::from(simd_json::to_vec(&write).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(incompatible.status(), StatusCode::BAD_REQUEST);
    let incompatible_body = to_bytes(incompatible.into_body(), 4_096).await.unwrap();
    let incompatible_json: serde_json::Value =
        serde_json::from_slice(&incompatible_body).expect("option error is JSON");
    assert_eq!(incompatible_json["error"], "invalid_request_option");
    assert_eq!(
        incompatible_json["msg"],
        "x-helix-warm is only valid for read requests"
    );
    assert_eq!(incompatible_json.get("code"), None);

    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transport_readiness_reports_direct_text_storage_as_ready() {
    let object_store: Arc<dyn object_store::ObjectStore> =
        Arc::new(object_store::memory::InMemory::new());
    let db = Arc::new(
        HelixDB::open_with_object_store("transport-readiness-missing", object_store)
            .await
            .unwrap(),
    );
    let router = http::router(ServerState::new(
        Arc::clone(&db),
        None,
        crate::StorageConfig::Memory,
    ));

    let liveness = router
        .clone()
        .oneshot(HttpRequest::get("/healthz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(liveness.status(), StatusCode::OK);
    let liveness_body = to_bytes(liveness.into_body(), 4_096).await.unwrap();
    let liveness_json: serde_json::Value = serde_json::from_slice(&liveness_body).unwrap();
    assert_eq!(liveness_json["ready"], true);
    assert_eq!(liveness_json["index_runtime"], "ready");
    assert_eq!(liveness_json.get("text_index_runtime"), None);
    assert_eq!(liveness_json["blocked_index_entity_count"], 0);

    let readiness = router
        .clone()
        .oneshot(HttpRequest::get("/readyz").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(readiness.status(), StatusCode::OK);

    let create = QueryRequest::write(
        batch::write_batch()
            .var_as(
                "operation",
                traversal::g()
                    .create_index_if_not_exists(IndexSpec::node_equality("Document", "rank")),
            )
            .returning(["operation"]),
    );
    let response = router
        .oneshot(
            HttpRequest::post("/v2/query")
                .header("content-type", "application/json")
                .body(Body::from(simd_json::to_vec(&create).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_enforces_writer_routing_deadlines_connection_churn_and_restart() {
    let token = ProcessLocalDatabaseToken::new("transport-grpc-restart").unwrap();
    let writer = Arc::new(
        HelixDB::open(HelixDbSource::InMemoryToken {
            token: token.clone(),
        })
        .await
        .unwrap(),
    );
    let mut grpc = GrpcAdapter::start(Arc::clone(&writer)).await;

    for _ in 0..4 {
        let mut client = HelixDbServerClient::connect(format!("http://{}", grpc.address))
            .await
            .unwrap();
        let health = client.health(HealthRequest {}).await.unwrap().into_inner();
        assert!(health.ready);
        assert_eq!(health.index_runtime, "ready");
        assert_eq!(health.blocked_index_entity_count, 0);
    }

    let mut expired = tonic::Request::new(QueryJsonRequest {
        body: vec![b' '; MAX_QUERY_BODY_BYTES / 2].into(),
        warm_only: false,
        require_writer: false,
        await_durable: None,
    });
    expired.set_timeout(Duration::from_millis(1));
    let deadline = grpc.client.execute_query(expired).await.unwrap_err();
    assert!(matches!(
        deadline.code(),
        tonic::Code::Cancelled | tonic::Code::DeadlineExceeded
    ));

    let insert = helix_db_testkit::transport_corpus::transport_query_corpus()
        .remove(0)
        .request();
    assert_eq!(
        grpc.execute_query(insert).await.unwrap(),
        expected_transport_observations()[0]
    );
    grpc.close().await.unwrap();

    let reopened = Arc::new(
        HelixDB::open(HelixDbSource::InMemoryToken {
            token: token.clone(),
        })
        .await
        .unwrap(),
    );
    let mut restarted = GrpcAdapter::start(reopened).await;
    let read = helix_db_testkit::transport_corpus::transport_query_corpus()
        .remove(1)
        .request();
    assert_eq!(
        restarted.execute_query(read).await.unwrap(),
        expected_transport_observations()[1]
    );
    restarted.close().await.unwrap();

    let writer = Arc::new(
        HelixDB::open(HelixDbSource::InMemoryToken {
            token: token.clone(),
        })
        .await
        .unwrap(),
    );
    writer.flush_writer().await.unwrap();
    let reader = Arc::new(
        HelixDB::open_reader(HelixDbSource::InMemoryToken { token })
            .await
            .unwrap(),
    );
    let mut read_transport = GrpcAdapter::start(reader).await;
    let count = QueryRequest::read(
        batch::read_batch()
            .var_as(
                "count",
                traversal::g().n(helix_ast::graph::NodeRef::all()).count(),
            )
            .returning(["count"]),
    );
    let body = simd_json::to_vec(&count).unwrap();
    let require_writer = read_transport
        .raw_query(QueryJsonRequest {
            body: body.into(),
            warm_only: false,
            require_writer: true,
            await_durable: None,
        })
        .await
        .unwrap_err();
    assert_eq!(require_writer.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        require_writer
            .metadata()
            .get(grpc::HELIX_ERROR_CODE_METADATA)
            .expect("writer routing status includes an error code")
            .to_str()
            .expect("error codes are ASCII"),
        "writer_mode_required"
    );

    let write_on_reader = read_transport
        .raw_query(QueryJsonRequest {
            body: simd_json::to_vec(&QueryRequest::write(batch::write_batch()))
                .unwrap()
                .into(),
            warm_only: false,
            require_writer: false,
            await_durable: None,
        })
        .await
        .unwrap_err();
    assert_eq!(write_on_reader.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        write_on_reader
            .metadata()
            .get(grpc::HELIX_ERROR_CODE_METADATA)
            .expect("reader-mode write status includes an error code")
            .to_str()
            .expect("error codes are ASCII"),
        "writer_mode_required"
    );

    read_transport.close().await.unwrap();
    writer.close().await.unwrap();
}

/// `count` space-separated distinct terms tagged `tag`.
fn distinct_terms(tag: &str, count: usize) -> String {
    (0..count)
        .map(|index| format!("{tag}x{index}"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Returns the operation ID named anywhere in a DDL receipt.
fn operation_id(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::Object(object) => object
            .get("operation_id")
            .and_then(serde_json::Value::as_str)
            .map(str::to_string)
            .or_else(|| object.values().find_map(operation_id)),
        serde_json::Value::Array(values) => values.iter().find_map(operation_id),
        serde_json::Value::Null
        | serde_json::Value::Bool(_)
        | serde_json::Value::Number(_)
        | serde_json::Value::String(_) => None,
    }
}

/// Writes `request`, retrying transaction conflicts with the index worker.
async fn write_retrying(db: &HelixDB, request: impl Fn() -> QueryRequest) -> serde_json::Value {
    for _ in 0..100 {
        match db.query(request()).await {
            Ok(result) => return result,
            Err(error) if error.is_transaction_conflict() => {}
            Err(error) => panic!("write failed: {error}"),
        }
    }
    panic!("write kept conflicting")
}

/// Waits up to a minute for `ready`.
async fn wait_until(why: &str, mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(60), async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect(why);
}

/// Waits up to a minute for an index operation to succeed.
async fn await_index_operation(db: &HelixDB, operation: &str) {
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
                Some("queued" | "running") => tokio::time::sleep(Duration::from_millis(10)).await,
                other => panic!("the index build did not succeed: {other:?}"),
            }
        }
    })
    .await
    .expect("the index activates");
}

/// Health responses over both transports count the entities the index worker
/// holds back, here a document indexed under doubled limits that no
/// publication under the vector-sized text batch can replace with the one
/// queued for it, without naming any: the health routes are unauthenticated.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_counts_the_index_entities_the_worker_holds_back() {
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let defaults = db::config::SearchIndexBackfillLimits::default();
    let batch = defaults.batch();
    // `try_new` gives text the same batch as vectors, far below the default
    // text batch, so the document below fits the doubled limits and its
    // replacement does not fit these.
    let narrow = db::config::SearchIndexBackfillLimits::try_new(
        batch,
        defaults.edge_property_read_batch(),
        defaults.text_artifacts(),
        defaults.text_compaction(),
    )
    .unwrap();
    let doubled = db::config::SearchIndexBackfillLimits::try_new(
        db::config::SearchIndexBatchLimits::try_new(
            batch.max_entities(),
            batch.max_input_bytes(),
            NonZeroU64::new(2 * batch.max_output_operations().get()).unwrap(),
            NonZeroU64::new(2 * batch.max_output_bytes().get()).unwrap(),
            batch.max_single_vector_output_bytes(),
        )
        .unwrap(),
        defaults.edge_property_read_batch(),
        defaults.text_artifacts(),
        defaults.text_compaction(),
    )
    .unwrap();
    let db = HelixDB::open_with_object_store_and_config(
        "health-blocked",
        Arc::clone(&store),
        db::DbConfig::new().with_search_index_backfill_limits(doubled),
    )
    .await
    .unwrap();
    // The document is published from the queue, not scanned by the build.
    let receipt = write_retrying(&db, || {
        QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "index",
                    traversal::g().create_index_if_not_exists(IndexSpec::node_text(
                        "Doc",
                        "body",
                        None::<&str>,
                    )),
                )
                .returning(["index"]),
        )
    })
    .await;
    let operation = operation_id(&receipt).expect("the index build was accepted");
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let status = db
                .query(QueryRequest::read(
                    batch::read_batch()
                        .var_as("status", traversal::g().get_index_operation(&operation))
                        .returning(["status"]),
                ))
                .await
                .unwrap();
            match status["status"]["status"].as_str() {
                Some("succeeded") => break,
                Some("queued" | "running") => tokio::time::sleep(Duration::from_millis(10)).await,
                other => panic!("the build did not succeed: {other:?}"),
            }
        }
    })
    .await
    .expect("the index activates");
    let created = write_retrying(&db, || {
        QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "created",
                    traversal::g().add_n(
                        "Doc",
                        vec![(
                            "body",
                            helix_ast::value::PropertyInput::from(distinct_terms("old", 24_000)),
                        )],
                    ),
                )
                .returning(["created"]),
        )
    })
    .await;
    let id = created["created"][0]["$id"].as_u64().unwrap();
    wait_until("the document publishes under doubled limits", || {
        db.index_operation_queue_stats().pending_operations == 0
    })
    .await;
    db.close().await.unwrap();

    let db = Arc::new(
        HelixDB::open_with_object_store_and_config(
            "health-blocked",
            store,
            db::DbConfig::new().with_search_index_backfill_limits(narrow),
        )
        .await
        .unwrap(),
    );
    write_retrying(&db, || {
        QueryRequest::write(
            batch::write_batch().var_as(
                "updated",
                traversal::g()
                    .n(helix_ast::graph::NodeRef::from(id))
                    .set_property("body", distinct_terms("new", 10_000)),
            ),
        )
    })
    .await;
    wait_until("the worker holds the replacement back", || {
        !db.blocked_index_entities().is_empty()
    })
    .await;
    let blocked = db.blocked_index_entities();
    assert_eq!(blocked.len(), 1);
    assert_eq!(
        (blocked[0].kind, blocked[0].id.get()),
        (db::index_lifecycle::IndexElementKind::Node, id)
    );
    assert_eq!(db.blocked_index_entity_count(), 1);

    let response = http::router(ServerState::new(
        Arc::clone(&db),
        None,
        crate::StorageConfig::Memory,
    ))
    .oneshot(HttpRequest::get("/healthz").body(Body::empty()).unwrap())
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let health: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 4_096).await.unwrap()).unwrap();
    assert_eq!(health["blocked_index_entity_count"], 1);
    assert_eq!(
        health
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>(),
        [
            "blocked_index_entity_count",
            "index_runtime",
            "mode",
            "ready",
            "storage"
        ]
        .into_iter()
        .collect::<std::collections::BTreeSet<_>>(),
        "health names no tenant or entity"
    );

    let mut grpc = GrpcAdapter::start(Arc::clone(&db)).await;
    let health = grpc
        .client
        .health(HealthRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(health.blocked_index_entity_count, 1);
    grpc.close().await.unwrap();
}

/// A duplicate unique node or edge value is a definitive conflict on every
/// transport: HTTP 409 with `retryable: false`, gRPC `FAILED_PRECONDITION`
/// with the public code, and a Cypher 409. None of the rejected writes
/// commits anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicate_unique_values_are_definitive_conflicts_on_every_transport() {
    for element in [
        helix_planner::catalog::ElementKind::Node,
        helix_planner::catalog::ElementKind::Edge,
    ] {
        let db = fresh_database(&format!("transport-unique-conflict-{element}")).await;
        let spec = match element {
            helix_planner::catalog::ElementKind::Node => {
                IndexSpec::node_unique_equality("User", "email")
            }
            helix_planner::catalog::ElementKind::Edge => {
                IndexSpec::edge_unique_equality("PAID", "email")
            }
        };
        let receipt = write_retrying(&db, || {
            QueryRequest::write(
                batch::write_batch()
                    .var_as(
                        "index",
                        traversal::g().create_index_if_not_exists(spec.clone()),
                    )
                    .returning(["index"]),
            )
        })
        .await;
        let operation = operation_id(&receipt).expect("the unique index build was accepted");
        await_index_operation(&db, &operation).await;
        let properties = |name: &str| {
            vec![
                (
                    "email",
                    helix_ast::value::PropertyInput::from("taken@example.com"),
                ),
                ("name", helix_ast::value::PropertyInput::from(name)),
            ]
        };
        let add: Box<dyn Fn(&str) -> QueryRequest> = match element {
            helix_planner::catalog::ElementKind::Node => Box::new(move |name| {
                QueryRequest::write(
                    batch::write_batch()
                        .var_as("user", traversal::g().add_n("User", properties(name)))
                        .returning(["user"]),
                )
            }),
            helix_planner::catalog::ElementKind::Edge => {
                let accounts = write_retrying(&db, || {
                    QueryRequest::write(
                        batch::write_batch()
                            .var_as(
                                "accounts",
                                traversal::g()
                                    .add_n(
                                        "Account",
                                        Vec::<(&str, helix_ast::value::PropertyInput)>::new(),
                                    )
                                    .id(),
                            )
                            .var_as(
                                "more",
                                traversal::g()
                                    .add_n(
                                        "Account",
                                        Vec::<(&str, helix_ast::value::PropertyInput)>::new(),
                                    )
                                    .id(),
                            )
                            .returning(["accounts", "more"]),
                    )
                })
                .await;
                let from = accounts["accounts"][0].as_u64().unwrap();
                let to = accounts["more"][0].as_u64().unwrap();
                Box::new(move |name| {
                    QueryRequest::write(
                        batch::write_batch()
                            .var_as(
                                "paid",
                                traversal::g().n(helix_ast::graph::NodeRef::id(from)).add_e(
                                    "PAID",
                                    helix_ast::graph::NodeRef::id(to),
                                    properties(name),
                                ),
                            )
                            .returning(["paid"]),
                    )
                })
            }
        };
        write_retrying(&db, || add("first")).await;
        let held = || async {
            let counted = match element {
                helix_planner::catalog::ElementKind::Node => {
                    traversal::g().n_with_label("User").count()
                }
                helix_planner::catalog::ElementKind::Edge => {
                    traversal::g().e_with_label("PAID").count()
                }
            };
            db.query(QueryRequest::read(
                batch::read_batch()
                    .var_as("count", counted)
                    .returning(["count"]),
            ))
            .await
            .unwrap()["count"]
                .clone()
        };

        let router = http::router(ServerState::new(
            Arc::clone(&db),
            None,
            crate::StorageConfig::Memory,
        ));
        let response = router
            .clone()
            .oneshot(
                HttpRequest::post("/v2/query")
                    .header("content-type", "application/json")
                    .body(Body::from(simd_json::to_vec(&add("http")).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT, "{element}");
        let body: serde_json::Value = serde_json::from_slice(
            &to_bytes(response.into_body(), MAX_QUERY_BODY_BYTES)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["error"], "unique_constraint_violation");
        assert_eq!(body["retryable"], false);
        let message = body["msg"].as_str().unwrap();
        assert!(!message.contains("taken@example.com"), "{message}");
        assert!(
            message.contains(&format!("existing {element} ")),
            "{message}"
        );

        let cypher = match element {
            helix_planner::catalog::ElementKind::Node => {
                "CREATE (:User {email: 'taken@example.com', name: 'cypher'})"
            }
            helix_planner::catalog::ElementKind::Edge => {
                "CREATE (:Account)-[:PAID {email: 'taken@example.com', name: 'cypher'}]->(:Account)"
            }
        };
        let response = router
            .oneshot(
                HttpRequest::post("/v2/cypher")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&db::cypher::Request::new(cypher)).unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT, "{element}");
        let body: serde_json::Value = serde_json::from_slice(
            &to_bytes(response.into_body(), MAX_QUERY_BODY_BYTES)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["error"], "unique_constraint_violation");
        assert_eq!(body["retryable"], false);
        let message = body["msg"].as_str().unwrap();
        assert!(!message.contains("taken@example.com"), "{message}");
        // The failed statement rolls back whole, endpoint nodes included.
        let nodes = || async {
            let counted = match element {
                helix_planner::catalog::ElementKind::Node => {
                    traversal::g().n_with_label("User").count()
                }
                helix_planner::catalog::ElementKind::Edge => {
                    traversal::g().n_with_label("Account").count()
                }
            };
            db.query(QueryRequest::read(
                batch::read_batch()
                    .var_as("count", counted)
                    .returning(["count"]),
            ))
            .await
            .unwrap()["count"]
                .clone()
        };
        let committed_nodes = match element {
            helix_planner::catalog::ElementKind::Node => 1,
            helix_planner::catalog::ElementKind::Edge => 2,
        };
        assert_eq!(
            nodes().await,
            serde_json::json!(committed_nodes),
            "{element}"
        );

        let mut grpc = GrpcAdapter::start(Arc::clone(&db)).await;
        let status = grpc
            .raw_query(QueryJsonRequest {
                body: simd_json::to_vec(&add("grpc")).unwrap().into(),
                warm_only: false,
                require_writer: false,
                await_durable: Some(true),
            })
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{element}");
        assert_eq!(
            status.metadata().get("helix-error-code").unwrap(),
            "unique_constraint_violation"
        );
        assert!(
            !status.message().contains("taken@example.com"),
            "{}",
            status.message()
        );
        assert!(
            status.message().contains(&format!("existing {element} ")),
            "{}",
            status.message()
        );

        assert_eq!(held().await, serde_json::json!(1), "{element}");
        grpc.close().await.unwrap();
    }
}

/// A write batch whose memo is larger than one query may use still plans and
/// commits over HTTP (#1361). Each lookup-guarded upsert step seeds four
/// memo groups, so 6,000 steps exceed the default 10,000-group allowance of
/// a single root and stay within the request's 50,000-group ceiling; the
/// planner pools its limits across the batch's roots, and plans the batch
/// on the blocking pool. The same batch then updates every node it created.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn upsert_batch_beyond_one_queries_planner_budget_commits_over_http() {
    const STEPS: usize = 6_000;
    let db = fresh_database("transport-large-upsert-batch").await;
    let receipt = write_retrying(&db, || {
        QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "index",
                    traversal::g()
                        .create_index_if_not_exists(IndexSpec::node_unique_equality("Doc", "key")),
                )
                .returning(["index"]),
        )
    })
    .await;
    await_index_operation(
        &db,
        &operation_id(&receipt).expect("the unique index build was accepted"),
    )
    .await;
    let upserts = |rank: i64| {
        let entries = (0..STEPS)
            .flat_map(|step| {
                let found = format!("found{step}");
                let key = format!("key-{step}");
                let entry = |name, condition, root| {
                    batch::BatchEntry::Query(Box::new(batch::NamedQuery {
                        name,
                        root,
                        condition,
                    }))
                };
                [
                    entry(
                        Some(found.clone()),
                        None,
                        traversal::g()
                            .n_with_label_where(
                                "Doc",
                                helix_ast::expr::Predicate::eq("key", key.as_str()),
                            )
                            .into_ast(),
                    ),
                    entry(
                        None,
                        Some(batch::BatchCondition::VarEmpty(found.clone())),
                        traversal::g()
                            .add_n(
                                "Doc",
                                vec![
                                    ("key", helix_ast::value::PropertyInput::from(key.as_str())),
                                    ("rank", helix_ast::value::PropertyInput::from(rank)),
                                    ("stale", helix_ast::value::PropertyInput::from(true)),
                                ],
                            )
                            .into_ast(),
                    ),
                    entry(
                        None,
                        Some(batch::BatchCondition::VarNotEmpty(found.clone())),
                        traversal::g()
                            .n(helix_ast::graph::NodeRef::var(found))
                            .set_property("rank", rank)
                            .remove_property("stale")
                            .into_ast(),
                    ),
                ]
            })
            .collect();
        QueryRequest::write(batch::WriteBatch {
            entries,
            returns: Vec::new(),
        })
    };
    let router = http::router(ServerState::new(
        Arc::clone(&db),
        None,
        crate::StorageConfig::Memory,
    ));
    let docs = || async {
        db.query(QueryRequest::read(
            batch::read_batch()
                .var_as(
                    "docs",
                    traversal::g()
                        .n_with_label("Doc")
                        .value_map(Some(vec!["key", "rank", "stale"])),
                )
                .returning(["docs"]),
        ))
        .await
        .unwrap()["docs"]
            .as_array()
            .unwrap()
            .clone()
    };

    for rank in [1_i64, 2] {
        let response = router
            .clone()
            .oneshot(
                HttpRequest::post("/v2/query")
                    .header("content-type", "application/json")
                    .header("x-helix-await-durable", "true")
                    .body(Body::from(simd_json::to_vec(&upserts(rank)).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), MAX_QUERY_BODY_BYTES)
            .await
            .unwrap();
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));

        // The first pass creates every node; the second finds each one
        // through the unique key, updates it, and creates nothing.
        let docs = docs().await;
        assert_eq!(docs.len(), STEPS);
        assert!(docs.iter().all(|doc| doc["rank"] == rank));
        assert!(docs.iter().all(|doc| (doc["stale"] == true) == (rank == 1)));
    }
    db.close().await.unwrap();
}

/// A batch that needs more planning than any one request may use answers
/// 429 `query_memory_limit_exceeded` over HTTP, telling the client to split
/// it, and writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_past_the_planning_ceiling_answers_429_over_http() {
    let db = fresh_database("transport-planning-ceiling").await;
    let ceiling = helix_planner::context::OptimizerLimits::default()
        .request_memo_groups
        .get();
    // Every entry is a distinct root with its own memo group.
    let request = QueryRequest::write(batch::WriteBatch {
        entries: (0..=ceiling)
            .map(|entry| {
                batch::BatchEntry::Query(Box::new(batch::NamedQuery {
                    name: None,
                    root: traversal::g()
                        .add_n(
                            "Step",
                            vec![("entry", helix_ast::value::PropertyInput::from(entry as i64))],
                        )
                        .into_ast(),
                    condition: None,
                }))
            })
            .collect(),
        returns: Vec::new(),
    });
    let body = simd_json::to_vec(&request).unwrap();
    assert!(body.len() < MAX_QUERY_BODY_BYTES);

    let response = http::router(ServerState::new(
        Arc::clone(&db),
        None,
        crate::StorageConfig::Memory,
    ))
    .oneshot(
        HttpRequest::post("/v2/query")
            .header("content-type", "application/json")
            .body(Body::from(body))
            .unwrap(),
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    let body = to_bytes(response.into_body(), MAX_QUERY_BODY_BYTES)
        .await
        .unwrap();
    let body = serde_json::from_slice::<serde_json::Value>(&body).unwrap();
    assert_eq!(
        body["error"],
        helix_ast::error_code::QueryErrorCode::QueryMemoryLimitExceeded.as_str()
    );
    assert_eq!(
        body["msg"],
        format!(
            "planner error: the request needs more than {ceiling} memo groups to plan; split the batch into smaller requests"
        )
    );
    let steps = db
        .query(QueryRequest::read(
            batch::read_batch()
                .var_as("steps", traversal::g().n_with_label("Step").count())
                .returning(["steps"]),
        ))
        .await
        .unwrap();
    assert_eq!(steps["steps"], serde_json::json!(0));
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn query_explain_http_and_grpc_expose_access_choice_and_residuals_without_executing() {
    let db = Arc::new(
        HelixDB::open(HelixDbSource::InMemory {
            database: "query-explain-transport".into(),
        })
        .await
        .unwrap(),
    );
    let state = ServerState::new(Arc::clone(&db), None, crate::StorageConfig::Memory);
    let router = http::router(state.clone());
    let grpc = grpc::GrpcService::new(state);

    let read = QueryRequest::read(
        batch::read_batch()
            .var_as(
                "edge",
                traversal::g()
                    .e_with_label("REL")
                    .has("namespace", "ns-a")
                    .has("stableKey", "k-1"),
            )
            .returning(["edge"]),
    );
    let read_body = serde_json::to_vec(&read).unwrap();

    let unindexed_http = router
        .clone()
        .oneshot(
            HttpRequest::post("/v2/query/explain")
                .header("content-type", "application/json")
                .body(Body::from(read_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unindexed_http.status(), StatusCode::OK);
    let unindexed_bytes = to_bytes(unindexed_http.into_body(), MAX_QUERY_BODY_BYTES)
        .await
        .unwrap();
    let unindexed: serde_json::Value = serde_json::from_slice(&unindexed_bytes).unwrap();
    assert_eq!(unindexed["accesses"][0]["strategy"], "label_scan");
    assert_eq!(
        unindexed["accesses"][0]["residual_predicates"],
        serde_json::json!(["namespace = ?", "stableKey = ?"])
    );

    let grpc_reply = crate::grpc::pb::helix_db_server_server::HelixDbServer::explain_query(
        &grpc,
        tonic::Request::new(grpc::pb::QueryJsonRequest {
            body: read_body.clone().into(),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let unindexed_grpc: serde_json::Value = serde_json::from_slice(&grpc_reply.body).unwrap();
    assert_eq!(unindexed_grpc["accesses"], unindexed["accesses"]);

    let receipt = db
        .query(QueryRequest::write(
            batch::write_batch()
                .var_as(
                    "idx",
                    traversal::g().create_index_if_not_exists(
                        helix_ast::index::IndexSpec::edge_equality("REL", "stableKey"),
                    ),
                )
                .returning(["idx"]),
        ))
        .await
        .unwrap();
    let operation_id = receipt["idx"]["operation_id"].as_str().unwrap().to_owned();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let status = db
                .query(QueryRequest::read(
                    batch::read_batch()
                        .var_as("status", traversal::g().get_index_operation(&operation_id))
                        .returning(["status"]),
                ))
                .await
                .unwrap();
            if status["status"]["status"] == "succeeded" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    let indexed_http = router
        .clone()
        .oneshot(
            HttpRequest::post("/v2/query/explain")
                .header("content-type", "application/json")
                .body(Body::from(read_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(indexed_http.status(), StatusCode::OK);
    let indexed_bytes = to_bytes(indexed_http.into_body(), MAX_QUERY_BODY_BYTES)
        .await
        .unwrap();
    let indexed: serde_json::Value = serde_json::from_slice(&indexed_bytes).unwrap();
    assert_eq!(indexed["accesses"][0]["strategy"], "equality_index");
    assert_eq!(
        indexed["accesses"][0]["indexes"],
        serde_json::json!([{"kind": "equality", "property": "stableKey", "unique": false}])
    );
    assert_eq!(
        indexed["accesses"][0]["residual_predicates"],
        serde_json::json!(["namespace = ?"])
    );

    let write = QueryRequest::write(
        batch::write_batch()
            .var_as(
                "created",
                traversal::g().add_n("Explained", vec![("name", "never-written")]),
            )
            .returning(["created"]),
    );
    let write_body = serde_json::to_vec(&write).unwrap();
    let write_explain = router
        .clone()
        .oneshot(
            HttpRequest::post("/v2/query/explain")
                .header("content-type", "application/json")
                .body(Body::from(write_body.clone()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(write_explain.status(), StatusCode::OK);

    let durable_reject = router
        .oneshot(
            HttpRequest::post("/v2/query/explain")
                .header("content-type", "application/json")
                .header("x-helix-await-durable", "true")
                .body(Body::from(write_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(durable_reject.status(), StatusCode::BAD_REQUEST);

    let count = db
        .query(QueryRequest::read(
            batch::read_batch()
                .var_as("count", traversal::g().n_with_label("Explained").count())
                .returning(["count"]),
        ))
        .await
        .unwrap();
    assert_eq!(count["count"], serde_json::json!(0));
    db.close().await.unwrap();
}
