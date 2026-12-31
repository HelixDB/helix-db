//! Axum HTTP transport for query execution and server health endpoints.

use std::net::SocketAddr;
use std::time::Instant;

use axum::body::{to_bytes, Body, Bytes};
use axum::extract::State;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use db::query_service::{CommitTimings, QueryMode, QueryResponse, QueryServiceError};
use helix_ast::error_code;
use helix_ast::query::{QueryRequest, QueryRequestType};
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::sync::watch;

use crate::server_timing;
use crate::state::{Health, ServerState};
use crate::MAX_QUERY_BODY_BYTES;

/// Serve the HTTP API.
pub async fn serve(
    addr: SocketAddr,
    state: ServerState,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), std::io::Error> {
    let listener = TcpListener::bind(addr).await?;
    tracing::info!(%addr, "HTTP server listening");
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async move {
            while !*shutdown.borrow() {
                if shutdown.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
}

pub(crate) fn router(state: ServerState) -> Router {
    // Paths stay literal: docs/scripts/check-openapi.mjs reads them from this
    // file. The Cypher and SQL paths equal `helix_cypher::api::{HTTP_PATH,
    // HTTP_EXPLAIN_PATH, HTTP_SQL_PATH, HTTP_SQL_EXPLAIN_PATH}`.
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/v2/diagnostics", get(diagnostics))
        .route("/v2/query", post(execute_query))
        .route("/v2/query/explain", post(explain_query))
        .route("/v2/cypher", post(execute_cypher))
        .route("/v2/cypher/explain", post(explain_cypher))
        .route("/v2/sql", post(execute_sql))
        .route("/v2/sql/explain", post(explain_sql))
        .with_state(state)
}

async fn healthz(State(state): State<ServerState>) -> Response {
    liveness(&state.health())
}

async fn readyz(State(state): State<ServerState>) -> Response {
    readiness(&state.health())
}

/// Liveness: 503 once storage failed or closed, when a restart is what the
/// server needs. A fenced writer stays 200 ([`Health::is_live`]).
pub(crate) fn liveness(health: &Health) -> Response {
    let status = if health.is_live() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    health_response(status, health)
}

/// Readiness: 503 until indexes are ready and from when storage stops
/// serving, fenced included ([`Health::is_ready`]).
pub(crate) fn readiness(health: &Health) -> Response {
    let status = if health.is_ready() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    health_response(status, health)
}

fn health_response(status: StatusCode, health: &Health) -> Response {
    json_response(
        status,
        &serde_json::json!({
            "ready": health.is_ready(),
            "mode": health.mode.as_str(),
            "storage": health.storage.as_str(),
            "index_runtime": health.index_readiness.code(),
            "blocked_index_entity_count": health.blocked_index_entity_count,
        }),
    )
}

/// `GET /v2/diagnostics` options.
#[derive(Debug, serde::Deserialize)]
struct DiagnosticsQuery {
    /// An audit to run beside the checks (`?audit=labels`); audits read
    /// stored data, so they run only when asked for.
    audit: Option<crate::diagnostics::Audit>,
}

/// Read-only checks of how this server is set up ([`crate::diagnostics`]).
async fn diagnostics(
    State(state): State<ServerState>,
    query: Result<axum::extract::Query<DiagnosticsQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let query = match query {
        Ok(axum::extract::Query(query)) => query,
        Err(rejection) => {
            return error_response(
                error_code::QueryErrorCode::InvalidRequestOption,
                rejection.body_text(),
            );
        }
    };
    json_response(
        StatusCode::OK,
        &crate::diagnostics::report(&state, query.audit).await,
    )
}

async fn execute_query(
    State(state): State<ServerState>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let options = match RequestOptions::from_headers(&headers) {
        Ok(options) => options,
        Err(error) => return error.into_response(),
    };
    let bytes = match read_body(body).await {
        Ok(bytes) => bytes,
        Err(response) => return *response,
    };
    let received = Instant::now();
    // simd-json parses a uniquely owned body in place and copies a shared
    // one. The request owns everything it needs, so the body is freed here
    // rather than held through planning and execution.
    let parsed = match bytes.try_into_mut() {
        Ok(mut body) => QueryRequest::from_json_slice_mut(&mut body),
        Err(shared) => QueryRequest::from_json_slice(&shared),
    };
    let request = match parsed {
        Ok(request) => request,
        Err(error) => {
            return timed(
                received,
                CommitTimings::default(),
                error_response(
                    error_code::QueryErrorCode::InvalidQueryJson,
                    format!("invalid query JSON: {error}"),
                ),
            );
        }
    };
    if let Err(error) = options.validate_for_request_type(request.request_type(), state.db_mode()) {
        return timed(received, CommitTimings::default(), error.into_response());
    }

    match state
        .query_service()
        .execute_query_with_mode_and_metrics_context(
            request,
            options.query_mode(),
            options.metrics_context,
        )
        .await
    {
        Ok(response) => timed(
            received,
            response.commit_timings(),
            query_response(response),
        ),
        Err(error) => timed(
            received,
            CommitTimings::default(),
            service_error_response(error),
        ),
    }
}

async fn explain_query(
    State(state): State<ServerState>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let options = match RequestOptions::from_headers(&headers) {
        Ok(options) => options,
        Err(error) => return error.into_response(),
    };
    let bytes = match read_body(body).await {
        Ok(bytes) => bytes,
        Err(response) => return *response,
    };
    let received = Instant::now();
    let parsed = match bytes.try_into_mut() {
        Ok(mut body) => QueryRequest::from_json_slice_mut(&mut body),
        Err(shared) => QueryRequest::from_json_slice(&shared),
    };
    let request = match parsed {
        Ok(request) => request,
        Err(error) => {
            return timed(
                received,
                CommitTimings::default(),
                error_response(
                    error_code::QueryErrorCode::InvalidQueryJson,
                    format!("invalid query JSON: {error}"),
                ),
            );
        }
    };
    if let Err(error) = options.validate_for_request_type(QueryRequestType::Read, state.db_mode()) {
        return timed(received, CommitTimings::default(), error.into_response());
    }

    let response = match state.query_service().explain_query(request).await {
        Ok(diagnostics) => json_response(StatusCode::OK, &diagnostics),
        Err(error) => service_error_response(error),
    };
    timed(received, CommitTimings::default(), response)
}

/// Report where the server time since `received` went. The clock starts once
/// the body is read, so a slow upload is not counted as execution.
fn timed(received: Instant, commit: CommitTimings, mut response: Response) -> Response {
    response.headers_mut().insert(
        server_timing::NAME,
        HeaderValue::try_from(server_timing::value(received.elapsed(), commit))
            .expect("server timing is visible ASCII"),
    );
    response
}

async fn read_body(body: Body) -> Result<Bytes, Box<Response>> {
    to_bytes(body, MAX_QUERY_BODY_BYTES).await.map_err(|error| {
        Box::new(error_response(
            error_code::QueryErrorCode::InvalidRequestBody,
            format!("failed to read request body: {error}"),
        ))
    })
}

/// Read the options and JSON body of a Cypher or SQL request, and when the
/// body had fully arrived.
async fn read_json_request<T: serde::de::DeserializeOwned>(
    headers: &HeaderMap,
    body: Body,
) -> Result<(RequestOptions, T, Instant), Box<Response>> {
    let options =
        RequestOptions::from_headers(headers).map_err(|error| Box::new(error.into_response()))?;
    let bytes = read_body(body).await?;
    let received = Instant::now();
    let request = serde_json::from_slice::<T>(&bytes).map_err(|error| {
        Box::new(timed(
            received,
            CommitTimings::default(),
            error_response(
                error_code::QueryErrorCode::InvalidQueryJson,
                error.to_string(),
            ),
        ))
    })?;
    Ok((options, request, received))
}

async fn explain_cypher(
    State(state): State<ServerState>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let (options, request, received) =
        match read_json_request::<db::cypher::Request>(&headers, body).await {
            Ok(request) => request,
            Err(response) => return *response,
        };
    let response = match request.compile() {
        Ok(request) => explain_compiled(&state, &options, request).await,
        Err(error) => cypher_error_response(error.into()),
    };
    timed(received, CommitTimings::default(), response)
}

/// `POST /v2/sql/explain`: translate one SQL statement, then plan it exactly
/// like `POST /v2/cypher/explain`.
async fn explain_sql(State(state): State<ServerState>, headers: HeaderMap, body: Body) -> Response {
    let (options, request, received) =
        match read_json_request::<db::cypher::sql::request::Request>(&headers, body).await {
            Ok(request) => request,
            Err(response) => return *response,
        };
    let response = match request.compile() {
        Ok(request) => explain_compiled(&state, &options, request).await,
        Err(error) => cypher_error_response(error.into()),
    };
    timed(received, CommitTimings::default(), response)
}

/// Explaining never executes, so even a modifying statement uses read options.
async fn explain_compiled(
    state: &ServerState,
    options: &RequestOptions,
    request: db::cypher::CompiledRequest,
) -> Response {
    if let Err(error) = options.validate_for_request_type(QueryRequestType::Read, state.db_mode()) {
        return error.into_response();
    }
    match state
        .query_service()
        .explain_compiled_cypher_scoped_controlled(
            request,
            db::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
            db::execution_control::ExecutionControl::from_timeout(db::cypher::DEFAULT_TIMEOUT),
            db::cypher::Limits::default(),
        )
        .await
    {
        Ok(explanation) => json_response(StatusCode::OK, &explanation),
        Err(error) => cypher_error_response(error),
    }
}

async fn execute_cypher(
    State(state): State<ServerState>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let (options, request, received) =
        match read_json_request::<db::cypher::Request>(&headers, body).await {
            Ok(request) => request,
            Err(response) => return *response,
        };
    let (commit, response) = match request.compile() {
        Ok(request) => execute_compiled(&state, &options, request).await,
        Err(error) => (
            CommitTimings::default(),
            cypher_error_response(error.into()),
        ),
    };
    timed(received, commit, response)
}

/// `POST /v2/sql`: translate one SQL statement to Cypher, then route and
/// execute it exactly like `POST /v2/cypher`.
async fn execute_sql(State(state): State<ServerState>, headers: HeaderMap, body: Body) -> Response {
    let (options, request, received) =
        match read_json_request::<db::cypher::sql::request::Request>(&headers, body).await {
            Ok(request) => request,
            Err(response) => return *response,
        };
    let (commit, response) = match request.compile() {
        Ok(request) => execute_compiled(&state, &options, request).await,
        Err(error) => (
            CommitTimings::default(),
            cypher_error_response(error.into()),
        ),
    };
    timed(received, commit, response)
}

/// Execute a compiled statement, returning its response with the time it
/// spent committing.
async fn execute_compiled(
    state: &ServerState,
    options: &RequestOptions,
    request: db::cypher::CompiledRequest,
) -> (CommitTimings, Response) {
    if let Err(error) = options.validate_for_request_type(request.request_type(), state.db_mode()) {
        return (CommitTimings::default(), error.into_response());
    }
    let result = state
        .query_service()
        .execute_compiled_cypher_json_scoped_controlled(
            request,
            options.query_mode(),
            db::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
            db::execution_control::ExecutionControl::from_timeout(db::cypher::DEFAULT_TIMEOUT),
            db::cypher::Limits::default(),
            options.metrics_context.clone(),
        )
        .await;
    match result {
        Ok(response) => (
            response.resources.commit,
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/json")],
                response.into_bytes(),
            )
                .into_response(),
        ),
        Err(error) => (CommitTimings::default(), cypher_error_response(error)),
    }
}

fn cypher_error_response(error: db::cypher::Error) -> Response {
    match error {
        db::cypher::Error::Query(error) => json_response(
            StatusCode::from_u16(helix_cypher::api::ErrorClass::of(&error).http_status())
                .expect("Cypher error classes use valid HTTP statuses"),
            &helix_cypher::api::ErrorBody::from(&error),
        ),
        db::cypher::Error::Storage(error) => service_error_response(QueryServiceError::Db(error)),
        db::cypher::Error::Json(error) => {
            service_error_response(QueryServiceError::JsonSerialize(error))
        }
    }
}

fn query_response(response: QueryResponse) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        response.into_json_bytes(),
    )
        .into_response()
}

pub(super) fn service_error_response(error: QueryServiceError) -> Response {
    error_response(error.error_code(), error.to_string())
}

#[derive(Serialize)]
struct QueryErrorEnvelope<'a> {
    error: error_code::QueryErrorCode,
    msg: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    retryable: Option<bool>,
}

/// The public envelope with the status and `retryable` hint of the code's
/// class ([`error_code::QueryFailureClass`]).
fn error_response(code: error_code::QueryErrorCode, message: impl Into<String>) -> Response {
    let class = code.failure_class();
    let message = message.into();
    json_response(
        StatusCode::from_u16(class.http_status())
            .expect("query failure classes use valid HTTP statuses"),
        &QueryErrorEnvelope {
            error: code,
            msg: &message,
            retryable: class.retryable(),
        },
    )
}

fn json_response(status: StatusCode, body: &(impl Serialize + ?Sized)) -> Response {
    match serde_json::to_vec(body) {
        Ok(body) => (status, [(header::CONTENT_TYPE, "application/json")], body).into_response(),
        Err(error) => {
            tracing::error!(%error, "failed to serialize HTTP JSON response");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(header::CONTENT_TYPE, "application/json")],
                r#"{"error":"response_serialization_error","msg":"failed to serialize response"}"#,
            )
                .into_response()
        }
    }
}

struct RequestOptions {
    warm_only: bool,
    require_writer: bool,
    await_durable: Option<bool>,
    metrics_context: helix_metrics::query::RequestContext,
}

impl RequestOptions {
    fn from_headers(headers: &HeaderMap) -> Result<Self, HttpError> {
        Ok(Self {
            warm_only: parse_bool_header(headers, "x-helix-warm")?,
            require_writer: parse_bool_header(headers, "x-helix-require-writer")?,
            await_durable: parse_optional_bool_header(headers, "x-helix-await-durable")?,
            metrics_context: crate::query_metrics_context(
                headers
                    .get(crate::TENANT_ID_HEADER_NAME)
                    .and_then(|value| value.to_str().ok()),
                headers
                    .get(header::USER_AGENT)
                    .and_then(|value| value.to_str().ok()),
            ),
        })
    }

    fn validate_for_request_type(
        &self,
        request_type: QueryRequestType,
        db_mode: db::HelixDbMode,
    ) -> Result<(), HttpError> {
        if self.warm_only && request_type != QueryRequestType::Read {
            return Err(HttpError::new(
                error_code::QueryErrorCode::InvalidRequestOption,
                "x-helix-warm is only valid for read requests",
            ));
        }
        if self.await_durable == Some(true) && request_type != QueryRequestType::Write {
            return Err(HttpError::new(
                error_code::QueryErrorCode::InvalidRequestOption,
                "x-helix-await-durable is only valid for write requests",
            ));
        }
        if self.require_writer && db_mode != db::HelixDbMode::Writer {
            return Err(HttpError::new(
                error_code::QueryErrorCode::WriterModeRequired,
                "request requires a writer but this server is read-only",
            ));
        }
        Ok(())
    }

    /// An absent `x-helix-await-durable` waits, so only an explicit `false`
    /// trades crash durability for latency.
    fn query_mode(&self) -> QueryMode {
        match (self.warm_only, self.await_durable) {
            (true, _) => QueryMode::Warm,
            (false, Some(false)) => QueryMode::ExecuteWithoutDurableWait,
            (false, None | Some(true)) => QueryMode::Execute,
        }
    }
}

fn parse_bool_header(headers: &HeaderMap, name: &'static str) -> Result<bool, HttpError> {
    parse_optional_bool_header(headers, name).map(|value| value.unwrap_or(false))
}

fn parse_optional_bool_header(
    headers: &HeaderMap,
    name: &'static str,
) -> Result<Option<bool>, HttpError> {
    let Some(value) = headers.get(name) else {
        return Ok(None);
    };
    let value = value.to_str().map_err(|_| {
        HttpError::new(
            error_code::QueryErrorCode::InvalidRequestOption,
            format!("{name} must be a UTF-8 boolean header"),
        )
    })?;
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(Some(true)),
        "false" | "0" => Ok(Some(false)),
        _ => Err(HttpError::new(
            error_code::QueryErrorCode::InvalidRequestOption,
            format!("{name} must be true or false"),
        )),
    }
}

#[derive(Debug)]
struct HttpError {
    code: error_code::QueryErrorCode,
    message: String,
}

impl HttpError {
    fn new(code: error_code::QueryErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    fn into_response(self) -> Response {
        error_response(self.code, self.message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warm_header_selects_warm_query_mode() {
        let mut headers = HeaderMap::new();
        headers.insert("x-helix-warm", "true".parse().expect("valid header"));

        let options = RequestOptions::from_headers(&headers).expect("valid request options");

        assert_eq!(options.query_mode(), QueryMode::Warm);
    }

    #[test]
    fn metrics_context_comes_from_the_tenant_and_user_agent_headers() {
        let mut headers = HeaderMap::new();
        headers.insert(
            crate::TENANT_ID_HEADER_NAME,
            "tenant-1".parse().expect("valid header"),
        );
        headers.insert(
            header::USER_AGENT,
            "helix-foundry/0.1.3 (linux)".parse().expect("valid header"),
        );

        let options = RequestOptions::from_headers(&headers).expect("valid request options");

        assert_eq!(
            options
                .metrics_context
                .tenant_id
                .as_ref()
                .map(helix_metrics::query::TenantId::as_str),
            Some("tenant-1")
        );
        assert_eq!(
            options
                .metrics_context
                .user_agent
                .as_ref()
                .map(helix_metrics::query::UserAgent::as_str),
            Some("helix-foundry/0.1.3")
        );

        headers.insert(
            crate::TENANT_ID_HEADER_NAME,
            " tenant-1".parse().expect("valid header bytes"),
        );
        headers.insert(
            header::USER_AGENT,
            axum::http::HeaderValue::from_bytes(b"caf\xc3\xa9/1").expect("valid header bytes"),
        );
        let options =
            RequestOptions::from_headers(&headers).expect("telemetry cannot reject a query");
        assert_eq!(
            options.metrics_context,
            helix_metrics::query::RequestContext::default()
        );
    }

    #[tokio::test]
    async fn query_errors_use_the_static_code_and_human_message_envelope() {
        let response = service_error_response(QueryServiceError::Db(
            db::error::HelixDbError::IndexOperationNotFound {
                operation_id: "018f0c58-6bc7-7c56-8d3d-9c5f18a0f001".to_string(),
            },
        ));
        let body = to_bytes(response.into_body(), 4_096)
            .await
            .expect("lifecycle error body is bounded");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("error body is JSON");

        assert_eq!(json["error"], "index_operation_not_found");
        assert!(json["msg"]
            .as_str()
            .expect("error message is a string")
            .contains("Index operation not found"));
        assert_eq!(json.get("code"), None);
        assert_eq!(json.get("retryable"), None);
    }

    #[tokio::test]
    async fn cypher_errors_follow_the_shared_error_contract() {
        let query = |category| {
            db::cypher::Error::Query(
                helix_cypher::QueryError::runtime(category, "detail", "msg")
                    .at(helix_cypher::Span { start: 1, end: 2 }),
            )
        };
        let cases = [
            (
                query("syntax_error"),
                StatusCode::BAD_REQUEST,
                "syntax_error",
            ),
            (
                query("resource_limit"),
                StatusCode::TOO_MANY_REQUESTS,
                "resource_limit",
            ),
            (
                query("access_mode_error"),
                StatusCode::SERVICE_UNAVAILABLE,
                "access_mode_error",
            ),
            (
                query("internal_planner_error"),
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_planner_error",
            ),
            (
                db::cypher::Error::Storage(db::error::HelixDbError::TransactionConflict(
                    "retry".to_string(),
                )),
                StatusCode::CONFLICT,
                "transaction_conflict",
            ),
            (
                db::cypher::Error::Json(serde_json::from_str::<u8>("x").expect_err("invalid JSON")),
                StatusCode::INTERNAL_SERVER_ERROR,
                "response_serialization_error",
            ),
        ];
        for (error, expected_status, expected_error) in cases {
            let is_query = matches!(error, db::cypher::Error::Query(_));
            let response = cypher_error_response(error);
            assert_eq!(response.status(), expected_status);
            let body = to_bytes(response.into_body(), 4_096)
                .await
                .expect("Cypher error body is bounded");
            let json: serde_json::Value =
                serde_json::from_slice(&body).expect("Cypher error body is JSON");
            assert_eq!(json["error"], expected_error);
            if is_query {
                assert_eq!(
                    json["details"],
                    serde_json::json!({"detail":"detail","phase":"runtime","span":{"start":1,"end":2}})
                );
            } else {
                assert_eq!(json.get("details"), None);
            }
        }
    }

    #[tokio::test]
    async fn writer_routing_on_a_reader_is_writer_mode_required() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-helix-require-writer",
            "true".parse().expect("valid header"),
        );
        let response = RequestOptions::from_headers(&headers)
            .expect("valid request options")
            .validate_for_request_type(QueryRequestType::Read, db::HelixDbMode::ReadOnly)
            .expect_err("a reader cannot serve writer-routed requests")
            .into_response();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = to_bytes(response.into_body(), 4_096)
            .await
            .expect("routing error body is bounded");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("error body is JSON");
        assert_eq!(json["error"], "writer_mode_required");
        assert_eq!(json.get("retryable"), None);
    }

    #[tokio::test]
    async fn terminal_write_outcomes_are_503_and_explicitly_not_retryable() {
        let response = service_error_response(QueryServiceError::Db(
            db::error::HelixDbError::WriterFencedCommitOutcomeUnknown,
        ));
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = to_bytes(response.into_body(), 4_096)
            .await
            .expect("terminal write error body is bounded");
        let json: serde_json::Value =
            serde_json::from_slice(&body).expect("terminal write error body is JSON");
        assert_eq!(json["error"], "writer_fenced_commit_outcome_unknown");
        assert_eq!(json["retryable"], false);
        assert!(json["msg"].is_string());
    }
}
