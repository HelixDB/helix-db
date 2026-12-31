use std::net::SocketAddr;
use std::time::Instant;

use db::query_service::{CommitTimings, QueryMode, QueryServiceError};
use helix_ast::error_code;
use helix_ast::query::{QueryRequest, QueryRequestType};
use tokio::sync::watch;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

use crate::server_timing;
use crate::state::{Health, ServerState};
use crate::MAX_QUERY_BODY_BYTES;

pub(crate) const HELIX_ERROR_CODE_METADATA: &str = "helix-error-code";

pub mod pb {
    tonic::include_proto!("helixdb.server.v1");
}

use pb::helix_db_server_server::{HelixDbServer, HelixDbServerServer};
use pb::{HealthRequest, HealthResponse, QueryJsonRequest, QueryJsonResponse};

/// Serve the gRPC API.
pub async fn serve(
    addr: SocketAddr,
    state: ServerState,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), tonic::transport::Error> {
    tracing::info!(%addr, "gRPC server listening");
    Server::builder()
        .add_service(server_service(state))
        .serve_with_shutdown(addr, async move {
            while !*shutdown.borrow() {
                if shutdown.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
}

#[derive(Clone)]
pub(crate) struct GrpcService {
    state: ServerState,
}

impl GrpcService {
    pub(crate) fn new(state: ServerState) -> Self {
        Self { state }
    }
}

pub(crate) fn server_service(state: ServerState) -> HelixDbServerServer<GrpcService> {
    const PROTOBUF_ENVELOPE_ALLOWANCE: usize = 1_024;

    HelixDbServerServer::new(GrpcService::new(state))
        .max_decoding_message_size(MAX_QUERY_BODY_BYTES + PROTOBUF_ENVELOPE_ALLOWANCE)
}

impl GrpcService {
    /// Route and execute a compiled Cypher or SQL statement under the
    /// request's options, recording telemetry with the request's `context`.
    /// The response comes with the time the statement spent committing.
    async fn execute_compiled(
        &self,
        request: QueryJsonRequest,
        query: db::cypher::CompiledRequest,
        context: helix_metrics::query::RequestContext,
    ) -> Result<(QueryJsonResponse, CommitTimings), Status> {
        validate_options_for_request_type(
            request.warm_only,
            request.require_writer,
            request.await_durable,
            query.request_type(),
            self.state.db_mode(),
        )?;
        let response = self
            .state
            .query_service()
            .execute_compiled_cypher_json_scoped_controlled(
                query,
                query_mode(request.warm_only, request.await_durable),
                db::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
                db::execution_control::ExecutionControl::from_timeout(db::cypher::DEFAULT_TIMEOUT),
                db::cypher::Limits::default(),
                context,
            )
            .await
            .map_err(cypher_status)?;
        let commit = response.resources.commit;
        Ok((
            QueryJsonResponse {
                body: response.into_bytes(),
            },
            commit,
        ))
    }

    /// Plan a compiled Cypher or SQL statement without executing it. Explaining
    /// never executes, so even a modifying statement uses read options.
    async fn explain_compiled(
        &self,
        request: QueryJsonRequest,
        query: db::cypher::CompiledRequest,
    ) -> Result<(QueryJsonResponse, CommitTimings), Status> {
        validate_options_for_request_type(
            request.warm_only,
            request.require_writer,
            request.await_durable,
            QueryRequestType::Read,
            self.state.db_mode(),
        )?;
        let explanation = self
            .state
            .query_service()
            .explain_compiled_cypher_scoped_controlled(
                query,
                db::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
                db::execution_control::ExecutionControl::from_timeout(db::cypher::DEFAULT_TIMEOUT),
                db::cypher::Limits::default(),
            )
            .await
            .map_err(cypher_status)?;
        let body = serde_json::to_vec(&explanation)
            .map_err(|e| status_from_service_error(QueryServiceError::JsonSerialize(e)))?;
        Ok((
            QueryJsonResponse { body: body.into() },
            CommitTimings::default(),
        ))
    }
}

#[tonic::async_trait]
impl HelixDbServer for GrpcService {
    async fn execute_cypher(
        &self,
        request: Request<QueryJsonRequest>,
    ) -> Result<Response<QueryJsonResponse>, Status> {
        let received = Instant::now();
        let context = metrics_context(&request);
        let request = request.into_inner();
        let result = async {
            let query = json_request::<db::cypher::Request>(&request.body)?
                .compile()
                .map_err(|e| cypher_status(e.into()))?;
            self.execute_compiled(request, query, context).await
        }
        .await;
        timed(received, result)
    }

    async fn explain_cypher(
        &self,
        request: Request<QueryJsonRequest>,
    ) -> Result<Response<QueryJsonResponse>, Status> {
        let received = Instant::now();
        let request = request.into_inner();
        let result = async {
            let query = json_request::<db::cypher::Request>(&request.body)?
                .compile()
                .map_err(|e| cypher_status(e.into()))?;
            self.explain_compiled(request, query).await
        }
        .await;
        timed(received, result)
    }

    async fn execute_sql(
        &self,
        request: Request<QueryJsonRequest>,
    ) -> Result<Response<QueryJsonResponse>, Status> {
        let received = Instant::now();
        let context = metrics_context(&request);
        let request = request.into_inner();
        let result = async {
            let query = json_request::<db::cypher::sql::request::Request>(&request.body)?
                .compile()
                .map_err(|e| cypher_status(e.into()))?;
            self.execute_compiled(request, query, context).await
        }
        .await;
        timed(received, result)
    }

    async fn explain_sql(
        &self,
        request: Request<QueryJsonRequest>,
    ) -> Result<Response<QueryJsonResponse>, Status> {
        let received = Instant::now();
        let request = request.into_inner();
        let result = async {
            let query = json_request::<db::cypher::sql::request::Request>(&request.body)?
                .compile()
                .map_err(|e| cypher_status(e.into()))?;
            self.explain_compiled(request, query).await
        }
        .await;
        timed(received, result)
    }

    async fn execute_query(
        &self,
        request: Request<QueryJsonRequest>,
    ) -> Result<Response<QueryJsonResponse>, Status> {
        let received = Instant::now();
        let metrics_context = metrics_context(&request);
        let result = async {
            let QueryJsonRequest {
                body,
                warm_only,
                require_writer,
                await_durable,
            } = request.into_inner();
            if body.len() > MAX_QUERY_BODY_BYTES {
                return Err(status_with_error_code(
                    error_code::QueryErrorCode::InvalidRequestBody,
                    format!("query body exceeds {MAX_QUERY_BODY_BYTES} bytes"),
                ));
            }
            // simd-json parses a uniquely owned body in place and copies a shared
            // one. The request owns everything it needs, so the body is freed here
            // rather than held through planning and execution.
            let parsed = match body.try_into_mut() {
                Ok(mut body) => QueryRequest::from_json_slice_mut(&mut body),
                Err(shared) => QueryRequest::from_json_slice(&shared),
            };
            let query = parsed.map_err(|error| {
                status_with_error_code(
                    error_code::QueryErrorCode::InvalidQueryJson,
                    format!("invalid query JSON: {error}"),
                )
            })?;
            validate_options_for_request_type(
                warm_only,
                require_writer,
                await_durable,
                query.request_type(),
                self.state.db_mode(),
            )?;
            let response = self
                .state
                .query_service()
                .execute_query_with_mode_and_metrics_context(
                    query,
                    query_mode(warm_only, await_durable),
                    metrics_context,
                )
                .await
                .map_err(status_from_service_error)?;
            let commit = response.commit_timings();
            let body = response.into_json_bytes().into();
            Ok((QueryJsonResponse { body }, commit))
        }
        .await;
        timed(received, result)
    }

    async fn explain_query(
        &self,
        request: Request<QueryJsonRequest>,
    ) -> Result<Response<QueryJsonResponse>, Status> {
        let received = Instant::now();
        let result = async {
            let QueryJsonRequest {
                body,
                warm_only,
                require_writer,
                await_durable,
            } = request.into_inner();
            if body.len() > MAX_QUERY_BODY_BYTES {
                return Err(status_with_error_code(
                    error_code::QueryErrorCode::InvalidRequestBody,
                    format!("query body exceeds {MAX_QUERY_BODY_BYTES} bytes"),
                ));
            }
            let parsed = match body.try_into_mut() {
                Ok(mut body) => QueryRequest::from_json_slice_mut(&mut body),
                Err(shared) => QueryRequest::from_json_slice(&shared),
            };
            let query = parsed.map_err(|error| {
                status_with_error_code(
                    error_code::QueryErrorCode::InvalidQueryJson,
                    format!("invalid query JSON: {error}"),
                )
            })?;
            validate_options_for_request_type(
                warm_only,
                require_writer,
                await_durable,
                QueryRequestType::Read,
                self.state.db_mode(),
            )?;
            let diagnostics = self
                .state
                .query_service()
                .explain_query(query)
                .await
                .map_err(status_from_service_error)?;
            let body = serde_json::to_vec(&diagnostics)
                .map_err(|e| status_from_service_error(QueryServiceError::JsonSerialize(e)))?;
            Ok((
                QueryJsonResponse { body: body.into() },
                CommitTimings::default(),
            ))
        }
        .await;
        timed(received, result)
    }

    async fn health(
        &self,
        _request: Request<HealthRequest>,
    ) -> Result<Response<HealthResponse>, Status> {
        Ok(Response::new(health_response(&self.state.health())))
    }
}

/// The gRPC health answer of one look at the server's health.
pub(crate) fn health_response(health: &Health) -> HealthResponse {
    HealthResponse {
        ready: health.is_ready(),
        mode: health.mode.as_str().to_string(),
        storage: health.storage.as_str().to_string(),
        index_runtime: health.index_readiness.code().to_string(),
        blocked_index_entity_count: health.blocked_index_entity_count,
    }
}

/// Attach where the server time since `received` went to the response
/// metadata. A failed request reports execution alone.
fn timed(
    received: Instant,
    result: Result<(QueryJsonResponse, CommitTimings), Status>,
) -> Result<Response<QueryJsonResponse>, Status> {
    let metadata = |commit| {
        server_timing::value(received.elapsed(), commit)
            .parse::<tonic::metadata::AsciiMetadataValue>()
            .expect("server timing is visible ASCII")
    };
    match result {
        Ok((response, commit)) => {
            let mut response = Response::new(response);
            response
                .metadata_mut()
                .insert(server_timing::NAME, metadata(commit));
            Ok(response)
        }
        Err(mut status) => {
            status
                .metadata_mut()
                .insert(server_timing::NAME, metadata(CommitTimings::default()));
            Err(status)
        }
    }
}

/// An unset `await_durable` waits, so only an explicit `false` trades crash
/// durability for latency.
fn query_mode(warm_only: bool, await_durable: Option<bool>) -> QueryMode {
    match (warm_only, await_durable) {
        (true, _) => QueryMode::Warm,
        (false, Some(false)) => QueryMode::ExecuteWithoutDurableWait,
        (false, None | Some(true)) => QueryMode::Execute,
    }
}

/// The telemetry context a request's metadata names: its tenant and user agent.
fn metrics_context<T>(request: &Request<T>) -> helix_metrics::query::RequestContext {
    let header = |name| {
        request
            .metadata()
            .get(name)
            .and_then(|value| value.to_str().ok())
    };
    crate::query_metrics_context(header(crate::TENANT_ID_HEADER_NAME), header("user-agent"))
}

/// Decode a Cypher or SQL body with the same size limit and error codes as
/// native queries.
fn json_request<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, Status> {
    if body.len() > MAX_QUERY_BODY_BYTES {
        return Err(status_with_error_code(
            error_code::QueryErrorCode::InvalidRequestBody,
            format!("query body exceeds {MAX_QUERY_BODY_BYTES} bytes"),
        ));
    }
    serde_json::from_slice(body).map_err(|error| {
        status_with_error_code(
            error_code::QueryErrorCode::InvalidQueryJson,
            error.to_string(),
        )
    })
}

/// Cypher diagnostics carry the HTTP error body ([`helix_cypher::api::ErrorBody`])
/// in the status details; storage and encoding failures report exactly as
/// native queries do.
fn cypher_status(error: db::cypher::Error) -> Status {
    use helix_cypher::api::ErrorClass;

    match error {
        db::cypher::Error::Query(error) => {
            let code = match ErrorClass::of(&error) {
                ErrorClass::InvalidQuery => tonic::Code::InvalidArgument,
                ErrorClass::ResourceLimit => tonic::Code::ResourceExhausted,
                ErrorClass::WriterRequired => tonic::Code::FailedPrecondition,
                ErrorClass::Internal => tonic::Code::Internal,
            };
            Status::with_details(
                code,
                error.message.clone(),
                serde_json::to_vec(&helix_cypher::api::ErrorBody::from(&error))
                    .expect("Cypher error serializes")
                    .into(),
            )
        }
        db::cypher::Error::Storage(error) => {
            status_from_service_error(QueryServiceError::Db(error))
        }
        db::cypher::Error::Json(error) => {
            status_from_service_error(QueryServiceError::JsonSerialize(error))
        }
    }
}

fn validate_options_for_request_type(
    warm_only: bool,
    require_writer: bool,
    await_durable: Option<bool>,
    request_type: QueryRequestType,
    db_mode: db::HelixDbMode,
) -> Result<(), Status> {
    if warm_only && request_type != QueryRequestType::Read {
        return Err(status_with_error_code(
            error_code::QueryErrorCode::InvalidRequestOption,
            "warm_only is only valid for read requests",
        ));
    }
    if await_durable == Some(true) && request_type != QueryRequestType::Write {
        return Err(status_with_error_code(
            error_code::QueryErrorCode::InvalidRequestOption,
            "await_durable is only valid for write requests",
        ));
    }
    if require_writer && db_mode != db::HelixDbMode::Writer {
        return Err(status_with_error_code(
            error_code::QueryErrorCode::WriterModeRequired,
            "request requires a writer but this server is read-only",
        ));
    }
    Ok(())
}

pub(super) fn status_from_service_error(error: QueryServiceError) -> Status {
    status_with_error_code(error.error_code(), error.to_string())
}

/// A status whose gRPC code is the error code's class code
/// ([`error_code::QueryFailureClass::grpc_code`]).
fn status_with_error_code(
    error_code: error_code::QueryErrorCode,
    message: impl Into<String>,
) -> Status {
    let mut status = Status::new(
        tonic::Code::from_i32(error_code.failure_class().grpc_code()),
        message.into(),
    );
    status.metadata_mut().insert(
        HELIX_ERROR_CODE_METADATA,
        tonic::metadata::MetadataValue::from_static(error_code.as_str()),
    );
    status
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_context_comes_from_tenant_and_user_agent_metadata() {
        let mut request = Request::new(());
        request.metadata_mut().insert(
            crate::TENANT_ID_HEADER_NAME,
            "tenant-1".parse().expect("valid metadata"),
        );
        request.metadata_mut().insert(
            "user-agent",
            "grpc-go/1.70.0 extra".parse().expect("valid metadata"),
        );
        let context = metrics_context(&request);
        assert_eq!(
            context
                .tenant_id
                .as_ref()
                .map(helix_metrics::query::TenantId::as_str),
            Some("tenant-1")
        );
        assert_eq!(
            context
                .user_agent
                .as_ref()
                .map(helix_metrics::query::UserAgent::as_str),
            Some("grpc-go/1.70.0")
        );
        assert_eq!(
            metrics_context(&Request::new(())),
            helix_metrics::query::RequestContext::default()
        );
    }

    #[test]
    fn cypher_statuses_follow_the_shared_error_classes() {
        let query = |category| {
            db::cypher::Error::Query(helix_cypher::QueryError::compile(category, "detail", "msg"))
        };
        let cases = [
            (query("syntax_error"), tonic::Code::InvalidArgument, None),
            (
                query("resource_limit"),
                tonic::Code::ResourceExhausted,
                None,
            ),
            (
                query("access_mode_error"),
                tonic::Code::FailedPrecondition,
                None,
            ),
            (query("internal_planner_error"), tonic::Code::Internal, None),
            (
                db::cypher::Error::Storage(db::error::HelixDbError::TransactionConflict(
                    "retry".to_string(),
                )),
                tonic::Code::Aborted,
                Some("transaction_conflict"),
            ),
            (
                db::cypher::Error::Storage(db::error::HelixDbError::UniqueConstraintViolation {
                    element: db::error::ElementKind::Node,
                    label: "User".to_string(),
                    property: "email".to_string(),
                    value: "\"taken@example.com\"".to_string(),
                    existing_id: 1,
                    attempted_id: 2,
                }),
                tonic::Code::FailedPrecondition,
                Some("unique_constraint_violation"),
            ),
            (
                db::cypher::Error::Json(serde_json::from_str::<u8>("x").expect_err("invalid JSON")),
                tonic::Code::Internal,
                Some("response_serialization_error"),
            ),
        ];
        for (error, expected_status_code, expected_error_code) in cases {
            let error_body = match &error {
                db::cypher::Error::Query(error) => Some(
                    serde_json::to_value(helix_cypher::api::ErrorBody::from(error))
                        .expect("Cypher error body serializes"),
                ),
                db::cypher::Error::Storage(_) | db::cypher::Error::Json(_) => None,
            };
            let status = cypher_status(error);
            assert_eq!(status.code(), expected_status_code);
            assert_eq!(
                status
                    .metadata()
                    .get(HELIX_ERROR_CODE_METADATA)
                    .map(|code| code.to_str().expect("error codes are ASCII")),
                expected_error_code
            );
            assert_eq!(
                error_body,
                (!status.details().is_empty()).then(|| {
                    serde_json::from_slice::<serde_json::Value>(status.details())
                        .expect("details are the Cypher error body")
                })
            );
        }
    }

    #[test]
    fn request_option_statuses_attach_the_request_option_code() {
        let status = validate_options_for_request_type(
            true,
            false,
            None,
            QueryRequestType::Write,
            db::HelixDbMode::Writer,
        )
        .expect_err("warm-only writes are invalid");

        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "warm_only is only valid for read requests"
        );
        assert_eq!(
            status
                .metadata()
                .get(HELIX_ERROR_CODE_METADATA)
                .expect("query statuses include an error code")
                .to_str()
                .expect("error codes are ASCII"),
            "invalid_request_option"
        );
    }
}
