//! Request-level query service for transport wrappers.
//!
//! This module owns the query contract between transports and the
//! planner/interpreter stack. HTTP and gRPC should call this boundary instead
//! of deserializing, planning, or serializing execution results themselves.

use std::collections::BTreeMap;
use std::sync::Arc;

use helix_ast::batch::{BatchQuery, ReadBatch, WriteBatch};
use helix_ast::error_code::QueryFailureClass;
use helix_ast::query::{QueryRequest, QueryRequestType, QueryValue};
use helix_metrics::{query, query::transport::OssQueryMetrics};
use helix_planner::{context::ParamBindings, diagnostics::PlannerDiagnostics, ir::NonEmptyString};
use serde::ser::{SerializeMap, Serializer};
use serde::Serialize;
use serde_json::Value as JsonValue;

use crate::encoding::keys::scope::DataScope;
use crate::encoding::property::property_value::PropertyValue as DbPropertyValue;
use crate::error::HelixDbError;
use crate::execution::interpreter::{
    ElementRef, ExecutionResult, ExecutionScalar, ExecutionValue, ReturnedValue, ReturnedValues,
};
use crate::execution_control::ExecutionControl;
pub use crate::query_resources::{CommitTimings, SubstringTimings};
use crate::HelixDB;

pub mod insight_tally;

/// Shared request executor used by server transports.
///
/// Clones share one [`insight_tally::InsightTally`] of the executions they
/// run without a storage namespace.
#[derive(Clone)]
pub struct HelixQueryService {
    db: Arc<HelixDB>,
    query_metrics: Option<OssQueryMetrics>,
    insights: Arc<insight_tally::InsightTally>,
}

impl HelixQueryService {
    /// Explain an already compiled Cypher request without executing the query.
    pub async fn explain_compiled_cypher_scoped_controlled(
        &self,
        request: crate::cypher::CompiledRequest,
        scope: DataScope,
        control: ExecutionControl,
        limits: crate::cypher::Limits,
    ) -> crate::cypher::Result<crate::cypher::Explanation> {
        crate::cypher::explain(&self.db, request, scope, control, limits).await
    }

    /// Execute an already compiled Cypher request after transport routing checks.
    /// Catalog acquisition, planning, parameters and transactions use this attempt.
    /// When anonymous telemetry is on, it records the statement's shape with every
    /// literal redacted and the request `context`, which does not select the
    /// storage namespace.
    pub async fn execute_compiled_cypher_json_scoped_controlled(
        &self,
        request: crate::cypher::CompiledRequest,
        mode: QueryMode,
        scope: DataScope,
        control: ExecutionControl,
        limits: crate::cypher::Limits,
        context: query::RequestContext,
    ) -> crate::cypher::Result<crate::cypher::EncodedResponse> {
        let observation = self
            .query_metrics
            .as_ref()
            .and_then(|_| QueryObservation::capture_cypher(&request, context));
        let started_at = std::time::Instant::now();
        let result = crate::cypher::execute_with::<crate::cypher::output::Json>(
            &self.db,
            crate::cypher::Input::Compiled(request),
            scope,
            mode,
            control,
            limits,
        )
        .await;
        if let (Some(query_metrics), Some(observation)) = (self.query_metrics.as_ref(), observation)
        {
            let _ = query_metrics.record(observation.event(
                result.as_ref().err().map(cypher_failure_class),
                None,
                started_at.elapsed(),
            ));
        }
        result
    }

    /// Create a query service.
    pub fn new(db: Arc<HelixDB>) -> Self {
        Self {
            db,
            query_metrics: None,
            insights: Arc::default(),
        }
    }

    /// Create a query service that emits one OSS server event per execution.
    pub fn with_query_metrics(db: Arc<HelixDB>, query_metrics: OssQueryMetrics) -> Self {
        Self {
            db,
            query_metrics: Some(query_metrics),
            insights: Arc::default(),
        }
    }

    /// Recent missing-index and unbounded-scan insights of the executions
    /// this service ran without a storage namespace, less those an active
    /// index now answers ([`insight_tally`]).
    pub fn planner_insights(&self) -> insight_tally::InsightSnapshot {
        self.insights.snapshot(&self.db.index_catalog_snapshot())
    }

    /// Execute an inline query.
    pub async fn execute_query(
        &self,
        request: QueryRequest,
    ) -> std::result::Result<QueryResponse, QueryServiceError> {
        self.execute_query_with_mode(request, QueryMode::Execute)
            .await
    }

    /// Execute an inline query with an explicit server transport mode.
    pub async fn execute_query_with_mode(
        &self,
        request: QueryRequest,
        mode: QueryMode,
    ) -> std::result::Result<QueryResponse, QueryServiceError> {
        self.execute_query_with_mode_and_metrics_context(request, mode, Default::default())
            .await
    }

    /// Execute an inline query and attach the transport's request context
    /// (tenant and user agent) to anonymous telemetry.
    ///
    /// This identity does not select the storage namespace. Call
    /// [`Self::execute_query_with_mode_scoped`] when execution must be tenant-scoped.
    /// A successful execution adds its plan's insights to
    /// [`Self::planner_insights`].
    pub async fn execute_query_with_mode_and_metrics_context(
        &self,
        request: QueryRequest,
        mode: QueryMode,
        context: query::RequestContext,
    ) -> std::result::Result<QueryResponse, QueryServiceError> {
        execute_query_on_observed(
            self.db.as_ref(),
            request,
            mode,
            context,
            self.query_metrics.as_ref(),
        )
        .await
        .inspect(|response| self.insights.record(response.diagnostics()))
    }

    /// Execute an inline query in a request storage namespace.
    pub async fn execute_query_scoped(
        &self,
        request: QueryRequest,
        tenant_scope: DataScope,
    ) -> std::result::Result<QueryResponse, QueryServiceError> {
        self.execute_query_with_mode_scoped(request, QueryMode::Execute, tenant_scope)
            .await
    }

    /// Execute an inline query with explicit server transport mode and storage namespace.
    pub async fn execute_query_with_mode_scoped(
        &self,
        request: QueryRequest,
        mode: QueryMode,
        tenant_scope: DataScope,
    ) -> std::result::Result<QueryResponse, QueryServiceError> {
        self.execute_query_with_mode_scoped_controlled(
            request,
            mode,
            tenant_scope,
            ExecutionControl::unlimited(),
        )
        .await
    }

    /// Execute an inline query with request-scoped monotonic cancellation.
    pub async fn execute_query_with_mode_scoped_controlled(
        &self,
        request: QueryRequest,
        mode: QueryMode,
        tenant_scope: DataScope,
        execution_control: ExecutionControl,
    ) -> std::result::Result<QueryResponse, QueryServiceError> {
        execute_query_on_scoped_observed(
            self.db.as_ref(),
            request,
            mode,
            tenant_scope,
            Default::default(),
            self.query_metrics.as_ref(),
            execution_control,
        )
        .await
    }

    /// Plan an inline query without executing it, returning value-free planner diagnostics.
    pub async fn explain_query(
        &self,
        request: QueryRequest,
    ) -> std::result::Result<PlannerDiagnostics, QueryServiceError> {
        self.explain_query_scoped(request, DataScope::LegacyUnscoped)
            .await
    }

    /// Plan an inline query in a request storage namespace without executing it.
    pub async fn explain_query_scoped(
        &self,
        request: QueryRequest,
        tenant_scope: DataScope,
    ) -> std::result::Result<PlannerDiagnostics, QueryServiceError> {
        self.explain_query_scoped_controlled(request, tenant_scope, ExecutionControl::unlimited())
            .await
    }

    /// Plan an inline query with request-scoped monotonic cancellation without executing it.
    pub async fn explain_query_scoped_controlled(
        &self,
        request: QueryRequest,
        tenant_scope: DataScope,
        execution_control: ExecutionControl,
    ) -> std::result::Result<PlannerDiagnostics, QueryServiceError> {
        explain_query_on_scoped_controlled(
            self.db.as_ref(),
            request,
            tenant_scope,
            execution_control,
        )
        .await
    }
}

pub(crate) async fn explain_query_on_scoped_controlled(
    db: &HelixDB,
    request: QueryRequest,
    tenant_scope: DataScope,
    execution_control: ExecutionControl,
) -> std::result::Result<PlannerDiagnostics, QueryServiceError> {
    request
        .check_nesting()
        .map_err(|error| QueryServiceError::InvalidRequest(error.to_string()))?;
    execution_control.check()?;
    let (batch, params) = match ValidatedQuery::from_request(request)? {
        ValidatedQuery::Read {
            batch, parameters, ..
        } => (BatchQuery::Read(batch), parameters),
        ValidatedQuery::Write { batch, parameters } => (BatchQuery::Write(batch), parameters),
    };
    let prepared = execution_control
        .run(db.planner_context_scoped_prepared(params, tenant_scope))
        .await?;
    execution_control.check()?;
    let entries = match &batch {
        BatchQuery::Read(batch) => batch.entries().len(),
        BatchQuery::Write(batch) => batch.entries.len(),
    };
    let planning = match entries > INLINE_PLANNING_ENTRIES {
        false => {
            let planning = plan_controlled(&batch, &prepared, || execution_control.check());
            drop(batch);
            planning
        }
        true => {
            crate::execution_control::run_blocking(&execution_control, move |probe| {
                let planning = plan_controlled(&batch, &prepared, || probe.check());
                drop(batch);
                Ok(planning)
            })
            .await?
        }
    }?;
    execution_control.check()?;
    Ok(planning.into_parts().1)
}

pub(crate) async fn execute_query_on_observed<B: ResponseBody>(
    db: &HelixDB,
    request: QueryRequest,
    mode: QueryMode,
    context: query::RequestContext,
    query_metrics: Option<&OssQueryMetrics>,
) -> std::result::Result<QueryResponse<B>, QueryServiceError> {
    execute_query_on_scoped_observed(
        db,
        request,
        mode,
        DataScope::LegacyUnscoped,
        context,
        query_metrics,
        ExecutionControl::unlimited(),
    )
    .await
}

/// Execute a query request in a request storage namespace.
pub async fn execute_query_on_scoped(
    db: &HelixDB,
    request: QueryRequest,
    mode: QueryMode,
    tenant_scope: DataScope,
) -> std::result::Result<QueryResponse, QueryServiceError> {
    execute_query_on_scoped_observed(
        db,
        request,
        mode,
        tenant_scope,
        Default::default(),
        None,
        ExecutionControl::unlimited(),
    )
    .await
}

pub(crate) async fn execute_query_on_scoped_observed<B: ResponseBody>(
    db: &HelixDB,
    request: QueryRequest,
    mode: QueryMode,
    tenant_scope: DataScope,
    context: query::RequestContext,
    query_metrics: Option<&OssQueryMetrics>,
    execution_control: ExecutionControl,
) -> std::result::Result<QueryResponse<B>, QueryServiceError> {
    // Telemetry, planning and execution walk the request recursively. A JSON
    // request is bounded by its text; one built in memory is bounded here.
    request
        .check_nesting()
        .map_err(|error| QueryServiceError::InvalidRequest(error.to_string()))?;
    let observation = query_metrics.and_then(|_| QueryObservation::capture(&request, context));
    let started_at = std::time::Instant::now();
    let result = match execution_control.check() {
        Ok(()) => match ValidatedQuery::from_request(request) {
            Ok(query) => match query.validate_mode(mode) {
                Ok(()) => execute_validated(db, query, tenant_scope, execution_control, mode).await,
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        },
        Err(error) => Err(error.into()),
    };
    if let (Some(query_metrics), Some(observation)) = (query_metrics, observation) {
        let planner_diagnostics = result
            .as_ref()
            .ok()
            .and_then(|response| serde_json::to_value(response.diagnostics()).ok());
        let _ = query_metrics.record(observation.event(
            result.as_ref().err().map(QueryServiceError::classify),
            planner_diagnostics,
            started_at.elapsed(),
        ));
    }
    result
}

/// How telemetry buckets a failed Cypher statement. Database failures
/// classify exactly as they do for native queries.
fn cypher_failure_class(error: &crate::cypher::Error) -> QueryFailureClass {
    use helix_cypher::api::ErrorClass;

    match error {
        crate::cypher::Error::Query(error) => match ErrorClass::of(error) {
            ErrorClass::InvalidQuery => QueryFailureClass::InvalidRequest,
            ErrorClass::ResourceLimit => QueryFailureClass::ResourceLimit,
            ErrorClass::WriterRequired => QueryFailureClass::Unavailable,
            ErrorClass::Internal => QueryFailureClass::Planning,
        },
        crate::cypher::Error::Storage(error) => error.error_code().failure_class(),
        crate::cypher::Error::Json(_) => QueryFailureClass::Internal,
    }
}

/// The telemetry bucket and message of a failure class. Classes that share a
/// bucket keep their own message.
fn telemetry_error(class: QueryFailureClass) -> query::QueryError {
    let (error_type, message) = match class {
        QueryFailureClass::InvalidRequest => (
            query::QueryErrorType::InvalidRequest,
            "query request was invalid",
        ),
        QueryFailureClass::NotFound => (
            query::QueryErrorType::InvalidRequest,
            "query named something that does not exist",
        ),
        QueryFailureClass::Planning => (query::QueryErrorType::Planning, "query planning failed"),
        QueryFailureClass::Conflict => (
            query::QueryErrorType::Conflict,
            "query conflicted with another transaction",
        ),
        QueryFailureClass::StateConflict => (
            query::QueryErrorType::Conflict,
            "query conflicted with the database state",
        ),
        QueryFailureClass::Backpressure => (
            query::QueryErrorType::Conflict,
            "query was rejected by index backpressure",
        ),
        QueryFailureClass::ResourceLimit => (
            query::QueryErrorType::Execution,
            "query exceeded its resource budget",
        ),
        QueryFailureClass::Timeout => (
            query::QueryErrorType::Execution,
            "query exceeded its deadline",
        ),
        QueryFailureClass::Unavailable => (
            query::QueryErrorType::Execution,
            "database could not serve the query",
        ),
        QueryFailureClass::CommitOutcomeUnknown => (
            query::QueryErrorType::Execution,
            "query commit outcome is unknown",
        ),
        QueryFailureClass::Internal => (query::QueryErrorType::Execution, "query execution failed"),
    };
    query::QueryError {
        error_type,
        message: message.to_owned(),
    }
}

struct QueryObservation {
    name: Option<query::QueryName>,
    raw_query: query::CanonicalQuery,
    query_type: query::QueryType,
    context: query::RequestContext,
}

impl QueryObservation {
    fn capture(request: &QueryRequest, context: query::RequestContext) -> Option<Self> {
        Some(Self {
            name: request
                .query_name()
                .and_then(|name| query::QueryName::new(name).ok()),
            raw_query: query::CanonicalQuery::from_telemetry_serializable(request.query()).ok()?,
            query_type: match request.request_type() {
                QueryRequestType::Read => query::QueryType::Read,
                QueryRequestType::Write => query::QueryType::Write,
            },
            context,
        })
    }

    /// Cypher statements record their shape with every literal replaced by `?`.
    fn capture_cypher(
        request: &crate::cypher::CompiledRequest,
        context: query::RequestContext,
    ) -> Option<Self> {
        let shape = helix_cypher::redact_literals(request.text()).ok()?;
        Some(Self {
            name: request
                .query_name()
                .and_then(|name| query::QueryName::new(name).ok()),
            raw_query: query::CanonicalQuery::from_telemetry_serializable(
                &serde_json::json!({ "cypher": shape }),
            )
            .ok()?,
            query_type: match request.request_type() {
                QueryRequestType::Read => query::QueryType::Read,
                QueryRequestType::Write => query::QueryType::Write,
            },
            context,
        })
    }

    fn event(
        self,
        failure: Option<QueryFailureClass>,
        planner_diagnostics: Option<JsonValue>,
        latency: std::time::Duration,
    ) -> query::QueryEvent {
        let outcome = match failure {
            None => query::QueryOutcome::Succeeded {
                warnings: Vec::new(),
            },
            Some(class) => query::QueryOutcome::Failed {
                errors: vec![telemetry_error(class)],
            },
        };
        query::QueryEvent::now(
            self.name,
            self.raw_query,
            self.query_type,
            u64::try_from(latency.as_micros()).unwrap_or(u64::MAX),
            self.context,
            outcome,
            planner_diagnostics,
        )
    }
}

async fn execute_validated<B: ResponseBody>(
    db: &HelixDB,
    query: ValidatedQuery,
    tenant_scope: DataScope,
    execution_control: ExecutionControl,
    mode: QueryMode,
) -> std::result::Result<QueryResponse<B>, QueryServiceError> {
    execution_control.check()?;
    let (batch, params, search_consistency) = match query {
        ValidatedQuery::Read {
            batch,
            parameters,
            search_consistency,
        } => (BatchQuery::Read(batch), parameters, search_consistency),
        ValidatedQuery::Write { batch, parameters } => {
            if db.is_reader_mode() {
                return Err(HelixDbError::WriterModeRequired {
                    actual: db.mode().as_str(),
                }
                .into());
            }
            (
                BatchQuery::Write(batch),
                parameters,
                helix_ast::query::SearchConsistency::Strong,
            )
        }
    };
    let prepared = execution_control
        .run(db.planner_context_scoped_prepared(params, tenant_scope))
        .await?;
    execution_control.check()?;
    let entries = match &batch {
        BatchQuery::Read(batch) => batch.entries().len(),
        BatchQuery::Write(batch) => batch.entries.len(),
    };
    // Planning costs CPU and memory in proportion to a batch's entries, so a
    // large batch plans on the blocking pool instead of stalling the async
    // workers other requests need. Either way planning stops with its
    // request. The plan owns every AST fragment it executes, so the request
    // tree is freed when planning ends rather than held until execution does.
    let (planning, prepared) = match entries > INLINE_PLANNING_ENTRIES {
        false => {
            let planning = plan_controlled(&batch, &prepared, || execution_control.check());
            drop(batch);
            (planning, prepared)
        }
        true => {
            crate::execution_control::run_blocking(&execution_control, move |probe| {
                let planning = plan_controlled(&batch, &prepared, || probe.check());
                drop(batch);
                Ok((planning, prepared))
            })
            .await?
        }
    };
    let planning = planning?;
    execution_control.check()?;
    // Planning and execution share the request's one parameter copy.
    let (params, proof) = prepared.into_execution_inputs();
    let (returns, commit_timings) = db
        .execute_prepared_returns_scoped_controlled(
            planning.plan(),
            params,
            tenant_scope,
            execution_control,
            proof,
            search_consistency,
            mode.commit_durability(),
        )
        .await?;
    let (_, diagnostics) = planning.into_parts();
    let mut response = QueryResponse::encode(&returns, diagnostics)?;
    response.commit_timings = commit_timings;
    Ok(response)
}

/// Batches with more entries than this plan on the blocking pool. Planning
/// takes about 10 µs per write entry, so a batch at this size still plans
/// inline in well under a millisecond.
const INLINE_PLANNING_ENTRIES: usize = 32;

/// Plan `batch`, stopping once `check` fails; a stopped plan fails with the
/// reason `check` gives.
fn plan_controlled(
    batch: &BatchQuery,
    prepared: &crate::PreparedPlannerContext,
    check: impl Fn() -> crate::error::Result<()>,
) -> std::result::Result<helix_planner::planning::PlanningOutput, QueryServiceError> {
    helix_planner::planning::plan_with_diagnostics_controlled(batch, prepared.context(), &|| {
        check().is_err()
    })
    .map_err(|error| {
        // Every stop reason is permanent, so `check` still reports it.
        let stopped = matches!(error, helix_planner::error::PlannerError::PlanningStopped);
        match check().err().filter(|_| stopped) {
            Some(reason) => QueryServiceError::Db(reason),
            None => QueryServiceError::Planner(error),
        }
    })
}

enum ValidatedQuery {
    Read {
        batch: ReadBatch,
        parameters: ParamBindings,
        search_consistency: helix_ast::query::SearchConsistency,
    },
    /// Write batches always search strongly; the type carries no choice.
    Write {
        batch: WriteBatch,
        parameters: ParamBindings,
    },
}

impl ValidatedQuery {
    fn from_request(request: QueryRequest) -> std::result::Result<Self, QueryServiceError> {
        let search_consistency = request.search_consistency();
        let (query, parameters, types) = request.into_query_with_types();
        let parameters = query_param_bindings(parameters, types)?;
        match query {
            BatchQuery::Read(batch) => Ok(Self::Read {
                batch,
                parameters,
                search_consistency,
            }),
            BatchQuery::Write(batch) => Ok(Self::Write { batch, parameters }),
        }
    }

    fn validate_mode(&self, mode: QueryMode) -> std::result::Result<(), QueryServiceError> {
        match (mode, self) {
            (QueryMode::Execute | QueryMode::ExecuteWithoutDurableWait, _)
            | (QueryMode::Warm, Self::Read { .. }) => Ok(()),
            (QueryMode::Warm, Self::Write { .. }) => Err(QueryServiceError::InvalidRequest(
                "warm queries must be read requests".to_string(),
            )),
        }
    }
}

/// Execution behavior for query requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryMode {
    /// Execute the query and return its results. A write returns once it, and
    /// every write it observed, is durable in object storage.
    Execute,
    /// As [`Self::Execute`], but a write returns once it is applied and visible
    /// on the writer, before its WAL upload. A crash before that upload loses
    /// the acknowledged write, and reader replicas see it only after it. Index
    /// DDL stays durable, and a read is unaffected. Extending an ID lease stays
    /// durable too, so the writer's first insert still waits for one upload.
    ExecuteWithoutDurableWait,
    /// Execute a read query through the normal path so caches are populated.
    Warm,
}

impl QueryMode {
    pub(crate) const fn commit_durability(self) -> crate::transaction::CommitDurability {
        match self {
            Self::ExecuteWithoutDurableWait => crate::transaction::CommitDurability::Applied,
            Self::Execute | Self::Warm => crate::transaction::CommitDurability::Durable,
        }
    }
}

/// Bind a request's values and the declared type of each typed one.
fn query_param_bindings(
    parameters: BTreeMap<String, QueryValue>,
    types: BTreeMap<String, helix_ast::query::QueryParamType>,
) -> std::result::Result<ParamBindings, QueryServiceError> {
    let non_empty = |name: String| {
        NonEmptyString::new(name).ok_or_else(|| {
            QueryServiceError::InvalidRequest("parameter name must not be empty".to_string())
        })
    };
    Ok(ParamBindings {
        values: BTreeMap::new(),
        query_values: parameters
            .into_iter()
            .map(|(name, value)| non_empty(name).map(|name| (name, value)))
            .collect::<std::result::Result<_, _>>()?,
        query_types: types
            .into_iter()
            .map(|(name, ty)| non_empty(name).map(|name| (name, ty)))
            .collect::<std::result::Result<_, _>>()?,
    })
}

/// Public response for query returns, encoded once from the interpreter result.
///
/// Ordinary graph-element streams expose public identity objects such as
/// `{"$id": 7}` rather than interpreter row state. Ranked search streams add
/// their public `$distance` or `$score` field, hybrid search adds
/// `$rrf_score` (plus the `$distance` and `$score` of the arms that found the
/// row), and grep adds `$match_count` and `$matches`. Rows with explicitly visible
/// bindings, paths, or sacks retain their annotated row envelope.
///
/// The body is either the exact JSON bytes transports send (the default) or,
/// for the embedded API, the equivalent `JsonValue`. Both serialize the
/// result directly, without an intermediate tree or copies of returned rows.
///
/// ```
/// use std::collections::BTreeMap;
///
/// use db::execution::interpreter::{ExecutionResult, ExecutionValue, ReturnedValue};
/// use db::query_service::QueryResponse;
/// use helix_planner::ir::NonEmptyString;
///
/// let response = QueryResponse::from_execution_result(ExecutionResult {
///     last: None,
///     variables: BTreeMap::new(),
///     returns: BTreeMap::from([
///         (NonEmptyString::new("users").unwrap(), ReturnedValue::EmptyList),
///         (
///             NonEmptyString::new("count").unwrap(),
///             ReturnedValue::Present(ExecutionValue::Count(2)),
///         ),
///     ]),
/// })
/// .unwrap();
/// assert_eq!(response.json_bytes(), br#"{"count":2,"users":[]}"#);
/// ```
#[derive(Debug, Clone)]
pub struct QueryResponse<B = Vec<u8>> {
    body: B,
    diagnostics: PlannerDiagnostics,
    commit_timings: CommitTimings,
}

/// Equality compares what the response says, not how long it took: two
/// identical writes compare equal whatever their commit timings.
impl<B: PartialEq> PartialEq for QueryResponse<B> {
    fn eq(&self, other: &Self) -> bool {
        self.body == other.body && self.diagnostics == other.diagnostics
    }
}

impl QueryResponse {
    /// Encode an interpreter result as the public JSON response bytes.
    pub fn from_execution_result(
        result: ExecutionResult,
    ) -> std::result::Result<Self, QueryServiceError> {
        Self::from_execution_result_with_diagnostics(result, PlannerDiagnostics::default())
    }

    /// Encode an interpreter result and keep its selected-plan diagnostics.
    /// Diagnostics remain separate from the public query result JSON so
    /// transports can forward them through metadata channels.
    pub fn from_execution_result_with_diagnostics(
        result: ExecutionResult,
        diagnostics: PlannerDiagnostics,
    ) -> std::result::Result<Self, QueryServiceError> {
        Self::encode(&result.returns, diagnostics)
    }

    /// Borrow the exact JSON response bytes.
    pub fn json_bytes(&self) -> &[u8] {
        &self.body
    }

    /// Move the JSON response bytes out without copying them.
    pub fn into_json_bytes(self) -> Vec<u8> {
        self.body
    }
}

impl QueryResponse<JsonValue> {
    /// Move the embedded API value out without copying it.
    pub(crate) fn into_value(self) -> JsonValue {
        self.body
    }
}

impl<B> QueryResponse<B> {
    /// Encode the requested returns exactly once, borrowing them.
    pub(crate) fn encode(
        returns: &ReturnedValues,
        diagnostics: PlannerDiagnostics,
    ) -> std::result::Result<Self, QueryServiceError>
    where
        B: ResponseBody,
    {
        Ok(Self {
            body: B::encode(&ReturnsJson(returns))?,
            diagnostics,
            commit_timings: CommitTimings::default(),
        })
    }

    /// Time the request spent committing; empty for a read and for a response
    /// encoded outside request execution.
    pub const fn commit_timings(&self) -> CommitTimings {
        self.commit_timings
    }

    /// Borrow the telemetry-safe diagnostics for the exact executed plan.
    pub const fn diagnostics(&self) -> &PlannerDiagnostics {
        &self.diagnostics
    }
}

/// Representation a response body is encoded into.
///
/// Both encodings consume the same serde event stream from [`ReturnsJson`],
/// so the embedded `JsonValue` always equals the transport bytes parsed back.
pub(crate) trait ResponseBody: Sized {
    fn encode(returns: &ReturnsJson<'_>) -> std::result::Result<Self, QueryServiceError>;
}

impl ResponseBody for Vec<u8> {
    fn encode(returns: &ReturnsJson<'_>) -> std::result::Result<Self, QueryServiceError> {
        serde_json::to_vec(returns).map_err(QueryServiceError::JsonSerialize)
    }
}

impl ResponseBody for JsonValue {
    fn encode(returns: &ReturnsJson<'_>) -> std::result::Result<Self, QueryServiceError> {
        serde_json::to_value(returns).map_err(QueryServiceError::JsonSerialize)
    }
}

// The serializers below borrow the interpreter result and emit the public
// JSON directly. Object keys are written in sorted order because the public
// shape was defined by `serde_json::Map`, which sorts its keys; numbers and
// strings reach the serializer as the same serde events that shape produced.

/// Requested returns as one JSON object keyed by return name.
pub(crate) struct ReturnsJson<'a>(&'a ReturnedValues);

impl Serialize for ReturnsJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_map(
            self.0
                .iter()
                .map(|(name, value)| (name.as_ref(), ReturnedJson(value))),
        )
    }
}

struct ReturnedJson<'a>(&'a ReturnedValue);

impl Serialize for ReturnedJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self.0 {
            ReturnedValue::Present(value) => ValueJson(value).serialize(serializer),
            ReturnedValue::EmptyList => serializer.collect_seq(std::iter::empty::<()>()),
        }
    }
}

struct ValueJson<'a>(&'a ExecutionValue);

impl Serialize for ValueJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self.0 {
            ExecutionValue::Stream(rows) => serializer.collect_seq(rows.iter().map(RowJson)),
            ExecutionValue::FoldedStream(folded) => {
                serializer.collect_seq(folded.rows().iter().map(RowJson))
            }
            ExecutionValue::Count(count) => serializer.serialize_u64(*count as u64),
            ExecutionValue::Bool(value) => serializer.serialize_bool(*value),
            ExecutionValue::Scalars(values) => {
                serializer.collect_seq(values.iter().map(ScalarJson))
            }
            // Lifecycle payloads keep their `JsonValue` round trip: the public
            // shape sorts their fields by name, unlike the derived field order.
            // They are single small values, never per-row data.
            ExecutionValue::IndexDdlReceipt(receipt) => serde_json::to_value(receipt)
                .map_err(serde::ser::Error::custom)?
                .serialize(serializer),
            ExecutionValue::IndexOperationStatus(status) => serde_json::to_value(status)
                .map_err(serde::ser::Error::custom)?
                .serialize(serializer),
        }
    }
}

static PUBLIC_DISTANCE: std::sync::LazyLock<NonEmptyString> =
    std::sync::LazyLock::new(|| NonEmptyString::from_static("$distance"));
static PUBLIC_MATCH_COUNT: std::sync::LazyLock<NonEmptyString> =
    std::sync::LazyLock::new(|| NonEmptyString::from_static("$match_count"));
static PUBLIC_MATCHES: std::sync::LazyLock<NonEmptyString> =
    std::sync::LazyLock::new(|| NonEmptyString::from_static("$matches"));
static PUBLIC_RRF_SCORE: std::sync::LazyLock<NonEmptyString> =
    std::sync::LazyLock::new(|| NonEmptyString::from_static(helix_planner::ir::RRF_SCORE_PROPERTY));
static PUBLIC_SCORE: std::sync::LazyLock<NonEmptyString> =
    std::sync::LazyLock::new(|| NonEmptyString::from_static("$score"));

struct RowJson<'a>(&'a crate::execution::interpreter::ExecutionRow);

impl Serialize for RowJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let row = self.0;
        match row.current.as_ref() {
            Some(ElementRef::Node(id) | ElementRef::Edge(id))
                if row.bindings.is_empty()
                    && row.binding_virtual_properties.is_empty()
                    && !row.path_visible
                    && !row.sack.is_visible() =>
            {
                // Public virtual properties in sorted key order around `$id`.
                let virtual_entry = |name: &'static std::sync::LazyLock<NonEmptyString>| {
                    row.virtual_properties
                        .get(name)
                        .map(|value| (AsRef::<str>::as_ref(&**name), value))
                };
                let before_id = virtual_entry(&PUBLIC_DISTANCE);
                let after_id = [
                    virtual_entry(&PUBLIC_MATCH_COUNT),
                    virtual_entry(&PUBLIC_MATCHES),
                    virtual_entry(&PUBLIC_RRF_SCORE),
                    virtual_entry(&PUBLIC_SCORE),
                ];
                let mut object = serializer.serialize_map(Some(
                    1 + usize::from(before_id.is_some()) + after_id.iter().flatten().count(),
                ))?;
                before_id
                    .map(|(name, value)| object.serialize_entry(name, &PropertyJson(&value)))
                    .transpose()?;
                object.serialize_entry("$id", id)?;
                after_id
                    .into_iter()
                    .flatten()
                    .try_for_each(|(name, value)| {
                        object.serialize_entry(name, &PropertyJson(&value))
                    })?;
                object.end()
            }
            Some(_) | None => {
                let mut object = serializer.serialize_map(Some(
                    2 + usize::from(row.path_visible) + usize::from(row.sack.is_visible()),
                ))?;
                object.serialize_entry("bindings", &BindingsJson(&row.bindings))?;
                object.serialize_entry("current", &row.current.as_ref().map(ElementJson))?;
                if row.path_visible {
                    object.serialize_entry("path", &PathJson(row.path.elements()))?;
                }
                if row.sack.is_visible() {
                    object.serialize_entry("sack", &row.sack.value().map(PropertyJson))?;
                }
                object.end()
            }
        }
    }
}

struct BindingsJson<'a>(&'a BTreeMap<NonEmptyString, ElementRef>);

impl Serialize for BindingsJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_map(
            self.0
                .iter()
                .map(|(name, element)| (name.as_ref(), ElementJson(element))),
        )
    }
}

struct PathJson<'a>(&'a [ElementRef]);

impl Serialize for PathJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(ElementJson))
    }
}

struct ElementJson<'a>(&'a ElementRef);

impl Serialize for ElementJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let (kind, id) = match self.0 {
            ElementRef::Node(id) => ("node", id),
            ElementRef::Edge(id) => ("edge", id),
        };
        serializer.collect_map([(kind, id)])
    }
}

struct ScalarJson<'a>(&'a ExecutionScalar);

impl Serialize for ScalarJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self.0 {
            ExecutionScalar::NodeId(id) | ExecutionScalar::EdgeId(id) => {
                serializer.serialize_u64(*id)
            }
            ExecutionScalar::String(value) => serializer.serialize_str(value),
            ExecutionScalar::Value(value) => PropertyJson(value).serialize(serializer),
            ExecutionScalar::Object(values) => serializer.collect_map(
                values
                    .iter()
                    .map(|(name, value)| (&**name, PropertyJson(value))),
            ),
        }
    }
}

/// A stored property in its public JSON form.
///
/// `f32` elements are widened to `f64` and non-finite floats become `null`,
/// matching the `JsonValue` numbers the public shape was defined by. Nested
/// arrays and objects recurse here so their `f32` elements are widened too.
struct PropertyJson<'a>(&'a DbPropertyValue);

impl Serialize for PropertyJson<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self.0 {
            DbPropertyValue::F32Array(values) => {
                serializer.collect_seq(values.iter().map(|value| f64::from(*value)))
            }
            DbPropertyValue::Array(values) => {
                serializer.collect_seq(values.iter().map(PropertyJson))
            }
            DbPropertyValue::Object(values) => serializer.collect_map(
                values
                    .iter()
                    .map(|(name, value)| (name, PropertyJson(value))),
            ),
            DbPropertyValue::Null
            | DbPropertyValue::Bool(_)
            | DbPropertyValue::I64(_)
            | DbPropertyValue::DateTime(_)
            | DbPropertyValue::F64(_)
            | DbPropertyValue::F32(_)
            | DbPropertyValue::String(_)
            | DbPropertyValue::Bytes(_)
            | DbPropertyValue::I64Array(_)
            | DbPropertyValue::F64Array(_)
            | DbPropertyValue::StringArray(_)
            | DbPropertyValue::DateTimeArray(_) => self.0.serialize(serializer),
        }
    }
}

/// Query service failures mapped by transports into protocol-specific errors.
#[derive(Debug, thiserror::Error)]
pub enum QueryServiceError {
    /// Request body or route parameters are invalid.
    #[error("invalid request: {0}")]
    InvalidRequest(String),

    /// Planning failed.
    #[error("planner error: {0}")]
    Planner(#[from] helix_planner::error::PlannerError),

    /// Execution failed.
    #[error("db error: {0}")]
    Db(#[from] HelixDbError),

    /// Response serialization failed.
    #[error("json serialization error: {0}")]
    JsonSerialize(serde_json::Error),

    /// Response serialization failed.
    #[error("json serialization error: {0}")]
    Serialize(simd_json::Error),
}

impl QueryServiceError {
    /// Classify this failure for transports and telemetry: the class of its
    /// public [`Self::error_code`].
    pub fn classify(&self) -> QueryFailureClass {
        self.error_code().failure_class()
    }

    /// Returns true when the request can be retried after a transaction conflict.
    pub fn is_transaction_conflict(&self) -> bool {
        matches!(self, Self::Db(error) if error.is_transaction_conflict())
    }

    /// Returns true when cooperative execution observed its monotonic deadline.
    pub fn is_deadline_exceeded(&self) -> bool {
        matches!(self, Self::Db(HelixDbError::QueryDeadlineExceeded))
    }

    /// Returns true when reader retirement cancelled an admitted read.
    pub fn is_cancelled_by_reader_retirement(&self) -> bool {
        matches!(
            self,
            Self::Db(HelixDbError::QueryCancelledByReaderRetirement)
        )
    }

    /// Returns true when fencing made a started commit's outcome unknowable.
    pub fn is_commit_outcome_unknown(&self) -> bool {
        matches!(
            self,
            Self::Db(HelixDbError::WriterFencedCommitOutcomeUnknown)
        )
    }

    /// Stable machine-readable code for this public query failure.
    pub fn error_code(&self) -> helix_ast::error_code::QueryErrorCode {
        match self {
            Self::InvalidRequest(_) => helix_ast::error_code::QueryErrorCode::InvalidRequest,
            Self::Planner(error) => error.error_code(),
            Self::Db(error) => error.error_code(),
            Self::JsonSerialize(_) | Self::Serialize(_) => {
                helix_ast::error_code::QueryErrorCode::ResponseSerializationError
            }
        }
    }

    /// Stable index lifecycle error code, when this failure belongs to that
    /// public compatibility surface.
    pub fn index_error_code(&self) -> Option<&'static str> {
        match self {
            Self::Db(error) => error.index_error_code(),
            Self::Planner(error) => error.index_error_code(),
            Self::InvalidRequest(_) | Self::JsonSerialize(_) | Self::Serialize(_) => None,
        }
    }
}

impl From<QueryServiceError> for HelixDbError {
    fn from(value: QueryServiceError) -> Self {
        match value {
            QueryServiceError::Db(error) => error,
            QueryServiceError::Planner(error) => HelixDbError::Planner(error),
            other @ (QueryServiceError::InvalidRequest(_)
            | QueryServiceError::JsonSerialize(_)
            | QueryServiceError::Serialize(_)) => HelixDbError::Query(other.to_string()),
        }
    }
}

#[cfg(test)]
impl QueryResponse {
    /// Parses the encoded body for assertions.
    pub(crate) fn json(&self) -> JsonValue {
        serde_json::from_slice(&self.body).expect("response body is JSON")
    }
}

#[cfg(test)]
mod datetime_param_tests;
#[cfg(test)]
mod index_membership_retention_tests;
#[cfg(test)]
mod index_membership_tests;
#[cfg(test)]
mod index_served_sources_tests;
#[cfg(test)]
mod planning_bounds_tests;
#[cfg(test)]
mod response_encoding_tests;
#[cfg(test)]
mod search_filter_tests;
#[cfg(test)]
mod selective_equality_tests;
#[cfg(test)]
mod unique_key_claims_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use helix_ast::batch::{read_batch, write_batch, BatchCondition};
    use helix_ast::expr::Predicate;
    use helix_ast::graph::{EdgeRef, NodeRef};
    use helix_ast::index::IndexSpec;
    use helix_ast::query::{QueryRequest, QueryValue};
    use helix_ast::traversal::{g, ShortestPathDirection};
    use helix_ast::value::PropertyInput;
    use slatedb::object_store::memory::InMemory;

    use crate::encoding::property::property_value::PropertyValue;
    use crate::execution::interpreter::{
        ExecutionRow, ExecutionValue, FoldedStream, RowVirtualProperties,
    };
    use crate::HelixDbSource;

    fn name(value: &str) -> NonEmptyString {
        NonEmptyString::new(value).expect("test name is non-empty")
    }

    fn unrenderable_datetime_result() -> ExecutionResult {
        ExecutionResult {
            last: None,
            variables: BTreeMap::new(),
            returns: BTreeMap::from([(
                name("value"),
                ReturnedValue::Present(ExecutionValue::Scalars(vec![ExecutionScalar::Value(
                    PropertyValue::DateTime(i64::MAX),
                )])),
            )]),
        }
    }

    fn row(current: ElementRef) -> ExecutionRow {
        let mut row = ExecutionRow::empty();
        row.current = Some(current);
        row
    }

    fn row_with_virtual_properties(
        current: ElementRef,
        virtual_properties: RowVirtualProperties,
    ) -> ExecutionRow {
        let mut row = row(current);
        row.virtual_properties = virtual_properties;
        row
    }

    fn recommends_node_equality_index(
        diagnostics: &PlannerDiagnostics,
        label: &str,
        property: &str,
    ) -> bool {
        diagnostics.insights.iter().any(|insight| {
            matches!(
                insight,
                helix_planner::diagnostics::PlannerInsight::MissingIndex(missing)
                    if missing.element == helix_planner::catalog::ElementKind::Node
                        && missing.label.as_ref() == label
                        && missing.property.as_ref() == property
                        && missing.index_kind
                            == helix_planner::diagnostics::SecondaryIndexKind::Equality
            )
        })
    }

    #[test]
    fn query_param_bindings_reject_empty_names() {
        for (values, types) in [
            (
                BTreeMap::from([(String::new(), QueryValue::Bool(true))]),
                BTreeMap::new(),
            ),
            (
                BTreeMap::new(),
                BTreeMap::from([(String::new(), helix_ast::query::QueryParamType::Bool)]),
            ),
        ] {
            let err = query_param_bindings(values, types)
                .expect_err("empty parameter name should be rejected");
            assert!(matches!(err, QueryServiceError::InvalidRequest(_)));
        }
    }

    #[test]
    fn validated_query_preserves_closed_request_kind() {
        assert!(matches!(
            ValidatedQuery::from_request(QueryRequest::read(read_batch())).unwrap(),
            ValidatedQuery::Read { .. }
        ));
        assert!(matches!(
            ValidatedQuery::from_request(QueryRequest::write(write_batch())).unwrap(),
            ValidatedQuery::Write { .. }
        ));
    }

    #[tokio::test]
    async fn query_service_write_reuses_its_planner_catalog_refresh() {
        let db = Arc::new(
            HelixDB::open(HelixDbSource::InMemory {
                database: "query-service-prepared-catalog".to_string(),
            })
            .await
            .expect("writer should open"),
        );
        db.wait_for_startup_cache_warm().await;
        // Start from a catalog planning may not reuse, so the write must load
        // exactly once.
        db.refresh_runtime_catalog(DataScope::LegacyUnscoped)
            .await
            .expect("explicit refresh succeeds");
        let service = HelixQueryService::new(Arc::clone(&db));
        let before = db.runtime_catalog_generation_for_tests(DataScope::LegacyUnscoped);

        service
            .execute_query(QueryRequest::write(write_batch().var_as(
                "created",
                g().add_n("User", Vec::<(&str, PropertyInput)>::new()),
            )))
            .await
            .expect("prepared write should execute");

        let after = db.runtime_catalog_generation_for_tests(DataScope::LegacyUnscoped);
        assert_eq!(after, before + 1, "planning is the request's only refresh");
    }

    #[tokio::test]
    async fn prepared_equality_lookup_uses_one_complete_point_read() {
        crate::index_lifecycle::secondary::EqualityReadObserver::default()
            .scope(async {
                const EMAIL: &str = "shared@example.com";

                let db = Arc::new(
                    HelixDB::open(HelixDbSource::InMemory {
                        database: "query-service-one-read-equality".to_string(),
                    })
                    .await
                    .expect("writer should open"),
                );
                db.wait_for_startup_cache_warm().await;
                db.install_index_for_tests(
                    crate::config::SecondaryIndexDefinition::node_equality("User", "email")
                        .expect("secondary index definition validates")
                        .try_into()
                        .expect("secondary index definition enters V2"),
                )
                .await
                .expect("secondary index becomes active");
                let service = HelixQueryService::new(Arc::clone(&db));
                service
                    .execute_query(QueryRequest::write(write_batch().var_as(
                        "created",
                        g().add_n("User", vec![("email", PropertyInput::from(EMAIL))]),
                    )))
                    .await
                    .expect("indexed node insert succeeds");
                let batch = read_batch()
                    .var_as(
                        "users",
                        g().n_with_label_where("User", Predicate::eq("email", EMAIL)),
                    )
                    .returning(["users"]);

                crate::index_lifecycle::secondary::reset_equality_read_metrics();
                service
                    .execute_query(QueryRequest::read(batch.clone()))
                    .await
                    .expect("prepared equality lookup succeeds");
                assert_eq!(
                    crate::index_lifecycle::secondary::equality_read_metrics(),
                    crate::index_lifecycle::secondary::SecondaryEqualityReadMetrics {
                        point_reads: 1,
                        multi_get_calls: 0,
                        scans: 0,
                        graph_reads: 0,
                    }
                );

                let parallel_batch = read_batch()
                    .var_as(
                        "first",
                        g().n_with_label_where("User", Predicate::eq("email", EMAIL)),
                    )
                    .var_as(
                        "second",
                        g().n_with_label_where("User", Predicate::eq("email", EMAIL)),
                    )
                    .returning(["first", "second"]);
                crate::index_lifecycle::secondary::reset_equality_read_metrics();
                service
                    .execute_query(QueryRequest::read(parallel_batch))
                    .await
                    .expect("parallel prepared equality lookups succeed");
                assert_eq!(
                    crate::index_lifecycle::secondary::equality_read_metrics().point_reads,
                    2,
                    "parallel contexts must retain the prepared catalog"
                );

                let prepared = db
                    .planner_context_scoped_prepared(
                        ParamBindings::default(),
                        DataScope::LegacyUnscoped,
                    )
                    .await
                    .expect("read request captures one exact catalog view");
                let prepared_plan =
                    helix_planner::planning::plan_read_batch(&batch, prepared.context())
                        .expect("prepared equality lookup plans");
                db.refresh_runtime_catalog(DataScope::LegacyUnscoped)
                    .await
                    .expect("a concurrent catalog publication succeeds");
                crate::index_lifecycle::secondary::reset_equality_read_metrics();
                db.execute_prepared_scoped_controlled(
                    &prepared_plan,
                    ParamBindings::default(),
                    DataScope::LegacyUnscoped,
                    ExecutionControl::unlimited(),
                    prepared.into_catalog_proof(),
                    helix_ast::query::SearchConsistency::Strong,
                    crate::transaction::CommitDurability::Durable,
                )
                .await
                .expect("the exact prepared read view survives a newer catalog publication");
                assert_eq!(
                    crate::index_lifecycle::secondary::equality_read_metrics().point_reads,
                    1
                );

                let plan = helix_planner::planning::plan_read_batch(
                    &batch,
                    &db.planner_context(ParamBindings::default()),
                )
                .expect("public equality lookup plans");
                crate::index_lifecycle::secondary::reset_equality_read_metrics();
                db.execute(&plan, ParamBindings::default())
                    .await
                    .expect("unprepared equality lookup retains its safe fallback");
                assert_eq!(
                    crate::index_lifecycle::secondary::equality_read_metrics(),
                    crate::index_lifecycle::secondary::SecondaryEqualityReadMetrics {
                        point_reads: 2,
                        multi_get_calls: 0,
                        scans: 0,
                        graph_reads: 0,
                    }
                );
            })
            .await
    }

    #[tokio::test]
    async fn prepared_reader_equality_lookup_reuses_its_exact_catalog_view() {
        crate::index_lifecycle::secondary::EqualityReadObserver::default()
            .scope(async {
                const EMAIL: &str = "reader@example.com";

                let object_store: Arc<dyn slatedb::object_store::ObjectStore> =
                    Arc::new(InMemory::new());
                let writer = Arc::new(
                    HelixDB::open_with_object_store_for_tests(
                        "query-service-reader-one-read-equality",
                        Arc::clone(&object_store),
                    )
                    .await
                    .expect("writer should initialize storage"),
                );
                writer
                    .install_index_for_tests(
                        crate::config::SecondaryIndexDefinition::node_equality("User", "email")
                            .expect("secondary index definition validates")
                            .try_into()
                            .expect("secondary index definition enters V2"),
                    )
                    .await
                    .expect("secondary index becomes active");
                HelixQueryService::new(Arc::clone(&writer))
                    .execute_query(QueryRequest::write(write_batch().var_as(
                        "created",
                        g().add_n("User", vec![("email", PropertyInput::from(EMAIL))]),
                    )))
                    .await
                    .expect("indexed node insert succeeds");
                writer
                    .flush_writer()
                    .await
                    .expect("writer state becomes reader-visible");

                let reader = Arc::new(
                    HelixDB::open_reader_with_object_store_for_tests(
                        "query-service-reader-one-read-equality",
                        object_store,
                    )
                    .await
                    .expect("reader should open"),
                );
                let service = HelixQueryService::new(Arc::clone(&reader));
                crate::index_lifecycle::secondary::reset_equality_read_metrics();
                service
                    .execute_query(QueryRequest::read(
                        read_batch()
                            .var_as(
                                "users",
                                g().n_with_label_where("User", Predicate::eq("email", EMAIL)),
                            )
                            .returning(["users"]),
                    ))
                    .await
                    .expect("reader equality lookup succeeds");
                assert_eq!(
                    crate::index_lifecycle::secondary::equality_read_metrics(),
                    crate::index_lifecycle::secondary::SecondaryEqualityReadMetrics {
                        point_reads: 1,
                        multi_get_calls: 0,
                        scans: 0,
                        graph_reads: 0,
                    }
                );

                reader.close().await.expect("reader closes");
                writer.close().await.expect("writer closes");
            })
            .await
    }

    #[tokio::test]
    async fn overlapping_runtime_refresh_preserves_guarded_graph_write_authority() {
        crate::index_lifecycle::secondary::EqualityReadObserver::default()
            .scope(async {
                let db = HelixDB::open(HelixDbSource::InMemory {
                    database: "query-service-guarded-prepared-catalog".to_string(),
                })
                .await
                .expect("writer should open");
                db.wait_for_startup_cache_warm().await;
                let batch = write_batch().var_as(
                    "created",
                    g().add_n("User", Vec::<(&str, PropertyInput)>::new()),
                );
                let prepared = db
                    .planner_context_scoped_prepared(
                        ParamBindings::default(),
                        DataScope::LegacyUnscoped,
                    )
                    .await
                    .expect("planner captures a gated catalog and read snapshot");
                let plan = helix_planner::planning::plan_write_batch(&batch, prepared.context())
                    .expect("write plans");
                db.refresh_runtime_catalog(DataScope::LegacyUnscoped)
                    .await
                    .expect("an overlapping in-memory catalog refresh succeeds");
                let observed_generation =
                    db.runtime_catalog_generation_for_tests(DataScope::LegacyUnscoped);

                crate::index_lifecycle::secondary::reset_equality_read_metrics();
                db.execute_prepared_scoped_controlled(
                    &plan,
                    ParamBindings::default(),
                    DataScope::LegacyUnscoped,
                    ExecutionControl::unlimited(),
                    prepared.into_catalog_proof(),
                    helix_ast::query::SearchConsistency::Strong,
                    crate::transaction::CommitDurability::Durable,
                )
                .await
                .expect("graph write opens under its prepared authority");

                assert_eq!(
                    db.runtime_catalog_generation_for_tests(DataScope::LegacyUnscoped),
                    observed_generation,
                    "a valid gated proof must not trigger a fallback catalog refresh"
                );
            })
            .await
    }

    #[tokio::test]
    async fn foreign_prepared_catalog_proof_cannot_skip_refresh() {
        let source = HelixDB::open(HelixDbSource::InMemory {
            database: "query-service-foreign-proof-source".to_string(),
        })
        .await
        .expect("source writer should open");
        let target = HelixDB::open(HelixDbSource::InMemory {
            database: "query-service-foreign-proof-target".to_string(),
        })
        .await
        .expect("target writer should open");
        source.wait_for_startup_cache_warm().await;
        target.wait_for_startup_cache_warm().await;
        let batch = write_batch().var_as(
            "created",
            g().add_n("User", Vec::<(&str, PropertyInput)>::new()),
        );
        let prepared = source
            .planner_context_scoped_prepared(ParamBindings::default(), DataScope::LegacyUnscoped)
            .await
            .expect("source planner catalog refreshes");
        let plan = helix_planner::planning::plan_write_batch(&batch, prepared.context())
            .expect("write plans");
        // Start from a catalog the fallback may not reuse, so it must load.
        target
            .refresh_runtime_catalog(DataScope::LegacyUnscoped)
            .await
            .expect("explicit refresh succeeds");
        let before = target.runtime_catalog_generation_for_tests(DataScope::LegacyUnscoped);

        target
            .execute_prepared_scoped_controlled(
                &plan,
                ParamBindings::default(),
                DataScope::LegacyUnscoped,
                ExecutionControl::unlimited(),
                prepared.into_catalog_proof(),
                helix_ast::query::SearchConsistency::Strong,
                crate::transaction::CommitDurability::Durable,
            )
            .await
            .expect("foreign proof safely falls back");

        assert_eq!(
            target.runtime_catalog_generation_for_tests(DataScope::LegacyUnscoped),
            before + 1
        );
    }

    #[tokio::test]
    async fn foreign_prepared_read_proof_cannot_authorize_an_index() {
        crate::index_lifecycle::secondary::EqualityReadObserver::default().scope(async {
        let source = HelixDB::open(HelixDbSource::InMemory {
            database: "query-service-foreign-read-proof-source".to_string(),
        })
        .await
        .expect("source writer should open");
        source
            .install_index_for_tests(
                crate::config::SecondaryIndexDefinition::node_equality("User", "email")
                    .expect("secondary index definition validates")
                    .try_into()
                    .expect("secondary index definition enters V2"),
            )
            .await
            .expect("source index becomes active");
        let batch = read_batch()
            .var_as(
                "users",
                g().n_with_label_where("User", Predicate::eq("email", "source@example.com")),
            )
            .returning(["users"]);
        let prepared = source
            .planner_context_scoped_prepared(ParamBindings::default(), DataScope::LegacyUnscoped)
            .await
            .expect("source read captures its exact catalog view");
        let plan = helix_planner::planning::plan_read_batch(&batch, prepared.context())
            .expect("source equality lookup plans");

        let target = HelixDB::open(HelixDbSource::InMemory {
            database: "query-service-foreign-read-proof-target".to_string(),
        })
        .await
        .expect("target writer should open");
        crate::index_lifecycle::secondary::reset_equality_read_metrics();
        let error = target
            .execute_prepared_scoped_controlled(
                &plan,
                ParamBindings::default(),
                DataScope::LegacyUnscoped,
                ExecutionControl::unlimited(),
                prepared.into_catalog_proof(),
                helix_ast::query::SearchConsistency::Strong,
                crate::transaction::CommitDurability::Durable,
            )
            .await
            .expect_err("foreign catalog authority must be discarded");
        assert!(matches!(
            error,
            HelixDbError::IndexLifecycleUnavailable {
                family: crate::error::IndexFamily::Secondary,
                reason: crate::error::IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
            }
        ));
        assert_eq!(
            crate::index_lifecycle::secondary::equality_read_metrics().point_reads,
            1,
            "foreign proof must fall back to the target catalog point read"
        );

        }).await
    }

    #[tokio::test]
    async fn expired_prepared_catalog_proof_cannot_skip_refresh() {
        let source = HelixDB::open(HelixDbSource::InMemory {
            database: "query-service-expired-proof-source".to_string(),
        })
        .await
        .expect("source writer should open");
        let target = HelixDB::open(HelixDbSource::InMemory {
            database: "query-service-expired-proof-target".to_string(),
        })
        .await
        .expect("target writer should open");
        source.wait_for_startup_cache_warm().await;
        target.wait_for_startup_cache_warm().await;
        let batch = write_batch().var_as(
            "created",
            g().add_n("User", Vec::<(&str, PropertyInput)>::new()),
        );
        let prepared = source
            .planner_context_scoped_prepared(ParamBindings::default(), DataScope::LegacyUnscoped)
            .await
            .expect("source planner catalog refreshes");
        let plan = helix_planner::planning::plan_write_batch(&batch, prepared.context())
            .expect("write plans");
        let proof = prepared.into_catalog_proof();
        source.close().await.expect("source writer closes");
        drop(source);
        // Start from a catalog the fallback may not reuse, so it must load.
        target
            .refresh_runtime_catalog(DataScope::LegacyUnscoped)
            .await
            .expect("explicit refresh succeeds");
        let before = target.runtime_catalog_generation_for_tests(DataScope::LegacyUnscoped);

        target
            .execute_prepared_scoped_controlled(
                &plan,
                ParamBindings::default(),
                DataScope::LegacyUnscoped,
                ExecutionControl::unlimited(),
                proof,
                helix_ast::query::SearchConsistency::Strong,
                crate::transaction::CommitDurability::Durable,
            )
            .await
            .expect("expired proof safely falls back");

        assert_eq!(
            target.runtime_catalog_generation_for_tests(DataScope::LegacyUnscoped),
            before + 1
        );
    }

    #[tokio::test]
    async fn cross_scope_prepared_catalog_proof_cannot_skip_refresh() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "query-service-cross-scope-proof".to_string(),
        })
        .await
        .expect("writer should open");
        db.wait_for_startup_cache_warm().await;
        let batch = write_batch().var_as(
            "created",
            g().add_n("User", Vec::<(&str, PropertyInput)>::new()),
        );
        let prepared = db
            .planner_context_scoped_prepared(ParamBindings::default(), DataScope::LegacyUnscoped)
            .await
            .expect("unscoped planner catalog refreshes");
        let plan = helix_planner::planning::plan_write_batch(&batch, prepared.context())
            .expect("write plans");
        let tenant_scope = DataScope::Tenant(
            crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000A")
                .expect("tenant ULID is valid"),
        );

        db.execute_prepared_scoped_controlled(
            &plan,
            ParamBindings::default(),
            tenant_scope,
            ExecutionControl::unlimited(),
            prepared.into_catalog_proof(),
            helix_ast::query::SearchConsistency::Strong,
            crate::transaction::CommitDurability::Durable,
        )
        .await
        .expect("cross-scope proof safely falls back");

        assert_eq!(db.runtime_catalog_generation_for_tests(tenant_scope), 1);
    }

    #[tokio::test]
    async fn public_plan_execution_remains_unverified() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "public-plan-catalog-refresh".to_string(),
        })
        .await
        .expect("writer should open");
        db.wait_for_startup_cache_warm().await;
        let before = db.runtime_catalog_generation_for_tests(DataScope::LegacyUnscoped);
        let context = db
            .planner_context_scoped(ParamBindings::default(), DataScope::LegacyUnscoped)
            .await
            .expect("public planner catalog refreshes");
        let plan = helix_planner::planning::plan_write_batch(
            &write_batch().var_as(
                "created",
                g().add_n("User", Vec::<(&str, PropertyInput)>::new()),
            ),
            &context,
        )
        .expect("write plans");

        db.execute_scoped(&plan, ParamBindings::default(), DataScope::LegacyUnscoped)
            .await
            .expect("public plan executes conservatively");

        assert_eq!(
            db.runtime_catalog_generation_for_tests(DataScope::LegacyUnscoped),
            before + 2,
            "uncoupled public planning and execution each refresh"
        );
    }

    #[test]
    fn query_service_rejects_parameter_value_that_disagrees_with_declared_type() {
        let error = QueryRequest::read(read_batch())
            .with_typed_parameter(
                "limit",
                helix_ast::query::QueryParamType::Bool,
                QueryValue::I64(1),
            )
            .expect_err("an i64 parameter must not satisfy a bool declaration");

        assert!(matches!(
            error,
            helix_ast::query::QueryError::ParameterTypeMismatch { .. }
        ));
    }

    #[tokio::test]
    async fn query_service_rejects_write_payload_disguised_as_read() {
        let db = Arc::new(
            HelixDB::open(HelixDbSource::InMemory {
                database: "query-service-mismatched-read-envelope".to_string(),
            })
            .await
            .expect("writer should open"),
        );
        let service = HelixQueryService::new(db);
        let write = QueryRequest::write(
            write_batch()
                .var_as(
                    "created",
                    g().add_n("Forbidden", Vec::<(&str, PropertyInput)>::new()),
                )
                .returning(["created"]),
        )
        .to_json_string()
        .expect("write request should serialize");
        let disguised = write.replacen(r#""request_type":"write""#, r#""request_type":"read""#, 1);
        simd_json::from_reader::<_, QueryRequest>(disguised.as_bytes())
            .expect_err("a read envelope must reject a write payload");

        let response = service
            .execute_query(QueryRequest::read(
                read_batch()
                    .var_as("count", g().n_with_label("Forbidden").count())
                    .returning(["count"]),
            ))
            .await
            .expect("postcondition read should execute");
        assert_eq!(response.json().get("count"), Some(&JsonValue::from(0)));
    }

    #[tokio::test]
    async fn query_service_rejects_mutation_ast_inside_read_batch() {
        let db = Arc::new(
            HelixDB::open(HelixDbSource::InMemory {
                database: "query-service-read-batch-mutation".to_string(),
            })
            .await
            .expect("writer should open"),
        );
        let service = HelixQueryService::new(db);
        let write = write_batch()
            .var_as(
                "created",
                g().add_n("Forbidden", Vec::<(&str, PropertyInput)>::new()),
            )
            .returning(["created"]);
        let write = QueryRequest::write(write)
            .to_json_string()
            .expect("write request should serialize");
        let disguised = write
            .replacen(r#""request_type":"write""#, r#""request_type":"read""#, 1)
            .replacen(r#""write":{"#, r#""read":{"#, 1);
        simd_json::from_reader::<_, QueryRequest>(disguised.as_bytes())
            .expect_err("a read batch must reject a mutation traversal");

        let response = service
            .execute_query(QueryRequest::read(
                read_batch()
                    .var_as("count", g().n_with_label("Forbidden").count())
                    .returning(["count"]),
            ))
            .await
            .expect("postcondition read should execute");
        assert_eq!(response.json().get("count"), Some(&JsonValue::from(0)));
    }

    #[test]
    fn query_response_serializes_as_top_level_returns_object() {
        let response = QueryResponse::from_execution_result(ExecutionResult {
            last: None,
            variables: BTreeMap::new(),
            returns: BTreeMap::from([
                (
                    name("count"),
                    ReturnedValue::Present(ExecutionValue::Count(2)),
                ),
                (
                    name("exists"),
                    ReturnedValue::Present(ExecutionValue::Bool(true)),
                ),
            ]),
        })
        .expect("serialize response");

        let value: JsonValue = serde_json::from_slice(response.json_bytes()).expect("valid json");

        assert_eq!(value["count"], JsonValue::from(2));
        assert_eq!(value["exists"], JsonValue::Bool(true));
        assert!(value.get("returns").is_none());
        assert!(value.get("diagnostics").is_none());
    }

    #[tokio::test]
    async fn planner_insights_tally_successful_executions_until_an_index_answers_them() {
        let db = Arc::new(
            HelixDB::open(HelixDbSource::InMemory {
                database: "query-service-insight-tally".to_string(),
            })
            .await
            .expect("writer should open"),
        );
        let service = HelixQueryService::new(Arc::clone(&db));
        let unindexed = || {
            QueryRequest::read(
                read_batch()
                    .var_as(
                        "users",
                        g().n_with_label_where("User", Predicate::eq("username", "ada")),
                    )
                    .var_as("count", g().n(NodeRef::var("users")).count())
                    .returning(["count"]),
            )
        };
        service.execute_query(unindexed()).await.unwrap();
        service.execute_query(unindexed()).await.unwrap();
        service
            .execute_query(QueryRequest::read(
                read_batch()
                    .var_as("users", g().n_with_label("User"))
                    .returning(["missing"]),
            ))
            .await
            .expect_err("an unknown return fails before it is tallied");

        // Clones share the tally; the scan the missing index bounds is
        // counted under that index only.
        let snapshot = service.clone().planner_insights();
        assert_eq!(snapshot.analyzed_queries, 2);
        assert_eq!(snapshot.evicted_insights, 0);
        assert_eq!(snapshot.insights.len(), 1, "{:?}", snapshot.insights);
        let count = &snapshot.insights[0];
        assert_eq!(count.queries, 2);
        assert_eq!(
            count.insight,
            insight_tally::TalliedInsight::MissingIndex {
                element: helix_planner::catalog::ElementKind::Node,
                label: name("User"),
                property: name("username"),
                index_kind: helix_planner::diagnostics::SecondaryIndexKind::Equality,
            }
        );

        db.install_index_for_tests(
            crate::config::SecondaryIndexDefinition::node_equality("User", "username")
                .unwrap()
                .try_into()
                .unwrap(),
        )
        .await
        .unwrap();
        service.execute_query(unindexed()).await.unwrap();
        let answered = service.planner_insights();
        assert_eq!(answered.analyzed_queries, 3);
        assert!(answered.insights.is_empty(), "{:?}", answered.insights);
    }

    #[tokio::test]
    async fn query_response_carries_executed_plan_diagnostics_outside_result_json() {
        const SECRET_LITERAL: &str = "secret-query-value";

        let db = Arc::new(
            HelixDB::open(HelixDbSource::InMemory {
                database: "query-service-planner-diagnostics".to_string(),
            })
            .await
            .expect("writer should open"),
        );
        let service = HelixQueryService::new(db);
        let request = QueryRequest::read(
            read_batch()
                .var_as(
                    "users",
                    g().n_with_label_where("User", Predicate::eq("username", SECRET_LITERAL)),
                )
                .var_as("count", g().n(NodeRef::var("users")).count())
                .returning(["count"]),
        );
        let observation = QueryObservation::capture(
            &request,
            query::RequestContext {
                tenant_id: Some(query::TenantId::new("tenant-1").expect("tenant ID")),
                user_agent: query::UserAgent::from_header("helix-foundry/0.1.3"),
            },
        )
        .expect("query observation");

        let response = service
            .execute_query(request)
            .await
            .expect("diagnostic query should execute");

        assert_eq!(response.json().get("count"), Some(&JsonValue::from(0)));
        let missing_index = response
            .diagnostics()
            .insights
            .iter()
            .find_map(|insight| match insight {
                helix_planner::diagnostics::PlannerInsight::MissingIndex(insight) => Some(insight),
                helix_planner::diagnostics::PlannerInsight::UnboundedScan(_)
                | helix_planner::diagnostics::PlannerInsight::DeepTraversal(_) => None,
            })
            .expect("selected residual filter should recommend an index");
        assert_eq!(missing_index.label.to_string(), "User");
        assert_eq!(missing_index.property.to_string(), "username");
        let unbounded_scan = response
            .diagnostics()
            .insights
            .iter()
            .find_map(|insight| match insight {
                helix_planner::diagnostics::PlannerInsight::UnboundedScan(insight) => Some(insight),
                helix_planner::diagnostics::PlannerInsight::MissingIndex(_)
                | helix_planner::diagnostics::PlannerInsight::DeepTraversal(_) => None,
            })
            .expect("selected residual filter should retain its unbounded scan facts");
        assert_eq!(
            unbounded_scan.element,
            helix_planner::catalog::ElementKind::Node
        );
        assert_eq!(unbounded_scan.label.as_ref().unwrap().as_ref(), "User");
        assert_eq!(
            unbounded_scan
                .predicate_properties
                .iter()
                .map(AsRef::as_ref)
                .collect::<Vec<_>>(),
            ["username"]
        );

        let diagnostics_json = serde_json::to_string(response.diagnostics())
            .expect("diagnostics should serialize for transports");
        assert!(!diagnostics_json.contains(SECRET_LITERAL));

        let public_json =
            std::str::from_utf8(response.json_bytes()).expect("response should be utf-8");
        assert_eq!(public_json, r#"{"count":0}"#);
        assert!(!public_json.contains("diagnostics"));

        let telemetry_event = observation
            .event(
                None,
                serde_json::to_value(response.diagnostics()).ok(),
                std::time::Duration::from_micros(42),
            )
            .into_telemetry()
            .expect("telemetry event");
        assert!(telemetry_event
            .properties
            .get("planner_diagnostics")
            .is_some());
        let telemetry_scan = telemetry_event.properties["planner_diagnostics"]["insights"]
            .as_array()
            .expect("planner insights are a JSON array")
            .iter()
            .find(|insight| insight["type"] == "unbounded_scan")
            .expect("telemetry carries the selected unbounded scan");
        assert_eq!(telemetry_scan["details"]["element"], "node");
        assert_eq!(telemetry_scan["details"]["label"], "User");
        assert_eq!(
            telemetry_scan["details"]["predicate_properties"],
            serde_json::json!(["username"])
        );
        assert!(!telemetry_event
            .properties
            .to_string()
            .contains(SECRET_LITERAL));
        assert_eq!(telemetry_event.properties["tenant_id"], "tenant-1");
        assert_eq!(
            telemetry_event.properties["user_agent"],
            "helix-foundry/0.1.3"
        );
        for sensitive in ["returned_rows", "parameters", "embeddings", "email"] {
            assert!(telemetry_event.properties.get(sensitive).is_none());
        }
    }

    #[tokio::test]
    async fn write_batch_drop_does_not_reanalyze_post_commit_catalog() {
        const SECRET_LITERAL: &str = "private@example.com";

        let db = Arc::new(
            HelixDB::open(HelixDbSource::InMemory {
                database: "query-diagnostics-write-drop-snapshot".to_string(),
            })
            .await
            .expect("writer should open"),
        );
        db.install_index_for_tests(
            crate::config::SecondaryIndexDefinition::node_equality("User", "email")
                .expect("secondary index definition is valid")
                .try_into()
                .expect("secondary index definition enters V2"),
        )
        .await
        .expect("secondary index becomes active");
        let service = HelixQueryService::new(Arc::clone(&db));
        let filter = || g().n_with_label_where("User", Predicate::eq("email", SECRET_LITERAL));
        let request = QueryRequest::write(
            write_batch()
                .var_as("users", filter())
                .var_as(
                    "dropped",
                    g().drop_index(IndexSpec::node_equality("User", "email")),
                )
                .returning(["users"]),
        );

        let response = service
            .execute_query(request)
            .await
            .expect("indexed read and following drop should execute");

        assert_eq!(
            response
                .diagnostics()
                .statistics
                .node_accesses
                .equality_index_lookups,
            1
        );
        assert!(!recommends_node_equality_index(
            response.diagnostics(),
            "User",
            "email"
        ));

        let refreshed = db
            .planner_context_scoped(ParamBindings::default(), DataScope::LegacyUnscoped)
            .await
            .expect("post-drop catalog refreshes");
        let post_drop = helix_planner::planning::plan_read_batch_with_diagnostics(
            &read_batch().var_as("users", filter()).returning(["users"]),
            &refreshed,
        )
        .expect("post-drop query replans");
        assert!(recommends_node_equality_index(
            post_drop.diagnostics(),
            "User",
            "email"
        ));

        let public_json = response.into_json_bytes();
        assert_eq!(public_json, br#"{"users":[]}"#);
        assert!(!public_json
            .windows(SECRET_LITERAL.len())
            .any(|window| window == SECRET_LITERAL.as_bytes()));
    }

    #[tokio::test]
    async fn captured_planning_output_survives_catalog_activation() {
        const SECRET_LITERAL: &str = "private@example.com";

        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "query-diagnostics-concurrent-create-snapshot".to_string(),
        })
        .await
        .expect("writer should open");
        let batch = BatchQuery::Read(
            read_batch()
                .var_as(
                    "users",
                    g().n_with_label_where("User", Predicate::eq("email", SECRET_LITERAL)),
                )
                .returning(["users"]),
        );
        let context = db
            .planner_context_scoped(ParamBindings::default(), DataScope::LegacyUnscoped)
            .await
            .expect("initial catalog snapshot loads");
        let planning = helix_planner::planning::plan_with_diagnostics(&batch, &context)
            .expect("query plans without an index");
        let expected_diagnostics = planning.diagnostics().clone();
        assert!(recommends_node_equality_index(
            &expected_diagnostics,
            "User",
            "email"
        ));

        db.install_index_for_tests(
            crate::config::SecondaryIndexDefinition::node_equality("User", "email")
                .expect("secondary index definition is valid")
                .try_into()
                .expect("secondary index definition enters V2"),
        )
        .await
        .expect("concurrent secondary index becomes active");
        let refreshed = db
            .planner_context_scoped(ParamBindings::default(), DataScope::LegacyUnscoped)
            .await
            .expect("active catalog refreshes");
        let current = helix_planner::planning::plan_with_diagnostics(&batch, &refreshed)
            .expect("query replans with the active index");
        assert!(!recommends_node_equality_index(
            current.diagnostics(),
            "User",
            "email"
        ));

        let result = db
            .execute_scoped_controlled(
                planning.plan(),
                ParamBindings::default(),
                DataScope::LegacyUnscoped,
                ExecutionControl::unlimited(),
            )
            .await
            .expect("captured scan plan executes after index activation");
        let (_, diagnostics) = planning.into_parts();
        let response = QueryResponse::from_execution_result_with_diagnostics(result, diagnostics)
            .expect("captured diagnostics enter the response");

        assert_eq!(response.diagnostics(), &expected_diagnostics);
        assert!(recommends_node_equality_index(
            response.diagnostics(),
            "User",
            "email"
        ));
        let public_json = response.into_json_bytes();
        assert_eq!(public_json, br#"{"users":[]}"#);
        assert!(!public_json
            .windows(SECRET_LITERAL.len())
            .any(|window| window == SECRET_LITERAL.as_bytes()));
    }

    #[tokio::test]
    async fn db_query_executes_shortest_path_after_query_writes() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "shortest-path-query".to_string(),
        })
        .await
        .expect("writer should open");

        let create = write_batch()
            .var_as("a", g().add_n("Node", Vec::<(&str, PropertyInput)>::new()))
            .var_as("b", g().add_n("Node", Vec::<(&str, PropertyInput)>::new()))
            .var_as("c", g().add_n("Node", Vec::<(&str, PropertyInput)>::new()))
            .var_as("a_id", g().n(NodeRef::var("a")).id())
            .var_as("b_id", g().n(NodeRef::var("b")).id())
            .var_as("c_id", g().n(NodeRef::var("c")).id())
            .var_as(
                "ab",
                g().n(NodeRef::var("a"))
                    .add_e(
                        "LINK",
                        NodeRef::var("b"),
                        Vec::<(&str, PropertyInput)>::new(),
                    )
                    .count(),
            )
            .var_as(
                "bc",
                g().n(NodeRef::var("b"))
                    .add_e(
                        "LINK",
                        NodeRef::var("c"),
                        Vec::<(&str, PropertyInput)>::new(),
                    )
                    .count(),
            )
            .returning(["a_id", "b_id", "c_id", "ab", "bc"]);

        let create_response = db
            .query(QueryRequest::write(create))
            .await
            .expect("fixture write should execute through query service");

        assert_eq!(create_response.get("a_id"), Some(&serde_json::json!([0])));
        assert_eq!(create_response.get("b_id"), Some(&serde_json::json!([1])));
        assert_eq!(create_response.get("c_id"), Some(&serde_json::json!([2])));
        assert_eq!(create_response.get("ab"), Some(&serde_json::json!(1)));
        assert_eq!(create_response.get("bc"), Some(&serde_json::json!(1)));

        let read = read_batch()
            .var_as("source", g().n(NodeRef::id(0)))
            .var_as("target", g().n(NodeRef::id(2)))
            .var_as("path", g().shortest_path(NodeRef::id(0), NodeRef::id(2), 3))
            .var_as(
                "var_path",
                g().shortest_path(NodeRef::var("source"), NodeRef::var("target"), 3),
            )
            .var_as(
                "param_path",
                g().shortest_path_with(
                    NodeRef::var("source"),
                    NodeRef::param("target_id"),
                    Some("LINK"),
                    ShortestPathDirection::Out,
                    2,
                ),
            )
            .var_as(
                "cutoff",
                g().shortest_path_with(
                    NodeRef::id(0),
                    NodeRef::id(2),
                    None::<&str>,
                    ShortestPathDirection::Out,
                    1,
                ),
            )
            .var_as(
                "reverse_in",
                g().shortest_path_with(
                    NodeRef::id(2),
                    NodeRef::id(0),
                    None::<&str>,
                    ShortestPathDirection::In,
                    3,
                ),
            )
            .var_as(
                "labeled",
                g().shortest_path_with(
                    NodeRef::id(0),
                    NodeRef::id(2),
                    Some("LINK"),
                    ShortestPathDirection::Both,
                    2,
                ),
            )
            .var_as(
                "missing_label",
                g().shortest_path_with(
                    NodeRef::id(0),
                    NodeRef::id(2),
                    Some("MISSING"),
                    ShortestPathDirection::Both,
                    2,
                ),
            )
            .var_as(
                "identity",
                g().shortest_path(NodeRef::id(0), NodeRef::id(0), 2),
            )
            .returning([
                "path",
                "var_path",
                "param_path",
                "cutoff",
                "reverse_in",
                "labeled",
                "missing_label",
                "identity",
            ]);

        let read = QueryRequest::read(read).with_parameter_value("target_id", QueryValue::I64(2));
        let response = db
            .query(read)
            .await
            .expect("shortest-path read should execute through query service");

        assert_eq!(response.get("path"), Some(&serde_json::json!([0, 1, 2])));
        assert_eq!(
            response.get("var_path"),
            Some(&serde_json::json!([0, 1, 2]))
        );
        assert_eq!(
            response.get("param_path"),
            Some(&serde_json::json!([0, 1, 2]))
        );
        assert_eq!(response.get("cutoff"), Some(&serde_json::json!([])));
        assert_eq!(
            response.get("reverse_in"),
            Some(&serde_json::json!([2, 1, 0]))
        );
        assert_eq!(response.get("labeled"), Some(&serde_json::json!([0, 1, 2])));
        assert_eq!(response.get("missing_label"), Some(&serde_json::json!([])));
        assert_eq!(response.get("identity"), Some(&serde_json::json!([0])));
    }

    #[tokio::test]
    async fn query_response_normalizes_graph_element_streams() {
        let db = HelixDB::open(HelixDbSource::InMemory {
            database: "query-service-normalized-graph-elements".to_string(),
        })
        .await
        .expect("writer should open");

        let write_users = write_batch()
            .var_as(
                "alice",
                g().add_n("User", vec![("name", PropertyInput::from("Alice"))]),
            )
            .var_as(
                "bob",
                g().add_n("User", vec![("name", PropertyInput::from("Bob"))]),
            )
            .var_as(
                "follow",
                g().n(NodeRef::var("alice")).add_e(
                    "FOLLOWS",
                    NodeRef::var("bob"),
                    vec![("since", PropertyInput::from("2026-07-24"))],
                ),
            )
            .var_as(
                "friends",
                g().n(NodeRef::var("alice"))
                    .out(Some("FOLLOWS"))
                    .value_map(Some(vec!["$id", "name"])),
            )
            .returning(["alice", "bob", "friends"]);

        assert_eq!(
            db.query(QueryRequest::write(write_users))
                .await
                .expect("user graph write should execute"),
            serde_json::json!({
                "alice": [{ "$id": 0 }],
                "bob": [{ "$id": 1 }],
                "friends": [{ "$id": 1, "name": "Bob" }],
            })
        );

        let mutations = write_batch()
            .var_as(
                "added_edge",
                g().n(NodeRef::id(1)).add_e(
                    "FOLLOWS",
                    NodeRef::id(0),
                    Vec::<(&str, PropertyInput)>::new(),
                ),
            )
            .var_as(
                "updated_node",
                g().n(NodeRef::id(0)).set_property("active", true),
            )
            .var_as(
                "updated_edge",
                g().e(EdgeRef::id(0)).remove_property("since"),
            )
            .returning(["added_edge", "updated_node", "updated_edge"]);

        assert_eq!(
            db.query(QueryRequest::write(mutations))
                .await
                .expect("graph mutations should execute"),
            serde_json::json!({
                "added_edge": [{ "$id": 1 }],
                "updated_node": [{ "$id": 0 }],
                "updated_edge": [{ "$id": 0 }],
            })
        );

        let reads = read_batch()
            .var_as("node", g().n(NodeRef::id(0)))
            .var_as("edge", g().e(EdgeRef::id(0)))
            .var_as("folded", g().n(NodeRef::id(1)).fold())
            .returning(["node", "edge", "folded"]);

        assert_eq!(
            db.query(QueryRequest::read(reads))
                .await
                .expect("raw graph reads should execute"),
            serde_json::json!({
                "node": [{ "$id": 0 }],
                "edge": [{ "$id": 0 }],
                "folded": [{ "$id": 1 }],
            })
        );
    }

    #[tokio::test]
    async fn query_response_uses_planner_shape_only_for_empty_returns() {
        let db = Arc::new(
            HelixDB::open(HelixDbSource::InMemory {
                database: "query-service-empty-return-shapes".to_string(),
            })
            .await
            .expect("writer should open"),
        );
        let service = HelixQueryService::new(db);

        let created = service
            .execute_query(QueryRequest::write(
                write_batch()
                    .var_as(
                        "created",
                        g().add_n("User", Vec::<(&str, PropertyInput)>::new()),
                    )
                    .returning(["created"]),
            ))
            .await
            .expect("fixture write should execute");
        assert_eq!(created.json_bytes(), br#"{"created":[{"$id":0}]}"#);

        let response = service
            .execute_query(
                QueryRequest::read(
                    read_batch()
                        .var_as("present_point", g().n(NodeRef::id(0)))
                        .var_as("present_list", g().n_with_label("User"))
                        .var_as("missing_point", g().n(NodeRef::id(999)))
                        .var_as("missing_list", g().n_with_label("Missing"))
                        .var_as(
                            "empty_membership",
                            g().n_with_label("User")
                                .where_(Predicate::is_in_param("orbit_id", "orbit_ids")),
                        )
                        .var_as("bounded_point", g().n_with_label("Missing").limit(1usize))
                        .var_as("empty_fold", g().n(NodeRef::id(999)).fold())
                        .var_as("seed", g().n_with_label("Missing"))
                        .var_as_if(
                            "skipped_point",
                            BatchCondition::PrevNotEmpty,
                            g().n(NodeRef::id(0)),
                        )
                        .var_as("count", g().n_with_label("Missing").count())
                        .returning([
                            "present_point",
                            "missing_point",
                            "missing_list",
                            "empty_membership",
                            "bounded_point",
                            "empty_fold",
                            "skipped_point",
                            "count",
                            "present_list",
                        ]),
                )
                .with_parameter_value("orbit_ids", QueryValue::Array(Vec::new())),
            )
            .await
            .expect("shape read should execute");

        assert_eq!(
            response.json_bytes(),
            br#"{"bounded_point":[],"count":0,"empty_fold":[],"empty_membership":[],"missing_list":[],"missing_point":[],"present_list":[{"$id":0}],"present_point":[{"$id":0}],"skipped_point":[]}"#
        );

        let mutation = service
            .execute_query(QueryRequest::write(
                write_batch()
                    .var_as("missing_mutation", g().n(NodeRef::id(999)).drop())
                    .returning(["missing_mutation"]),
            ))
            .await
            .expect("empty mutation should remain successful");
        assert_eq!(mutation.json_bytes(), br#"{"missing_mutation":[]}"#);

        let empty_returns = service
            .execute_query(QueryRequest::read(
                read_batch().var_as("ignored", g().n(NodeRef::id(999))),
            ))
            .await
            .expect("empty return declaration should execute");
        assert_eq!(empty_returns.json_bytes(), br#"{}"#);
    }

    #[test]
    fn query_response_uses_the_shape_of_the_binding_that_executed() {
        std::thread::Builder::new()
            .name("query-service-return-shape".to_string())
            .stack_size(16 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("query service test runtime builds")
                    .block_on(
                        query_response_uses_the_shape_of_the_binding_that_executed_contract(),
                    );
            })
            .expect("query service test thread starts")
            .join()
            .expect("query service test thread completes");
    }

    async fn query_response_uses_the_shape_of_the_binding_that_executed_contract() {
        let db = Arc::new(
            HelixDB::open(HelixDbSource::InMemory {
                database: "query-service-runtime-return-shape".to_string(),
            })
            .await
            .expect("writer should open"),
        );
        let service = HelixQueryService::new(db);
        let created = service
            .execute_query(QueryRequest::write(
                write_batch()
                    .var_as(
                        "created",
                        g().add_n("User", Vec::<(&str, PropertyInput)>::new()),
                    )
                    .returning(["created"]),
            ))
            .await
            .expect("fixture write should execute");
        assert_eq!(created.json_bytes(), br#"{"created":[{"$id":0}]}"#);

        let empty_scalar_batch = read_batch()
            .var_as("result", g().n_with_label("Missing").count())
            .for_each_param(
                "items",
                read_batch().var_as("result", g().n(NodeRef::id(999))),
            )
            .returning(["result"]);

        let skipped = service
            .execute_query(
                QueryRequest::read(empty_scalar_batch.clone())
                    .with_parameter_value("items", QueryValue::Array(Vec::new())),
            )
            .await
            .expect("empty for_each should preserve the earlier binding");
        assert_eq!(skipped.json_bytes(), br#"{"result":0}"#);

        let executed = service
            .execute_query(QueryRequest::read(empty_scalar_batch).with_parameter_value(
                "items",
                QueryValue::Array(vec![QueryValue::Object(BTreeMap::new())]),
            ))
            .await
            .expect("non-empty for_each should replace the earlier binding");
        assert_eq!(executed.json_bytes(), br#"{"result":[]}"#);

        let present_scalar = service
            .execute_query(
                QueryRequest::read(
                    read_batch()
                        .var_as("result", g().n_with_label("User").count())
                        .for_each_param(
                            "items",
                            read_batch().var_as("result", g().n(NodeRef::id(999))),
                        )
                        .returning(["result"]),
                )
                .with_parameter_value("items", QueryValue::Array(Vec::new())),
            )
            .await
            .expect("empty for_each should not rewrite a non-empty scalar");
        assert_eq!(present_scalar.json_bytes(), br#"{"result":1}"#);
    }

    #[tokio::test]
    async fn query_service_wrappers_delegate_execute_warm_and_scoped_reads() {
        let db = Arc::new(
            HelixDB::open(HelixDbSource::InMemory {
                database: "query-service-wrappers".to_string(),
            })
            .await
            .expect("writer should open"),
        );
        let service = HelixQueryService::new(db);
        let request = QueryRequest::read(
            read_batch()
                .var_as("count", g().n(NodeRef::id(999)).count())
                .returning(["count"]),
        );

        let execute = service
            .execute_query(request.clone())
            .await
            .expect("execute wrapper should delegate");
        let warm = service
            .execute_query_with_mode(request.clone(), QueryMode::Warm)
            .await
            .expect("warm wrapper should delegate");
        let scoped = service
            .execute_query_scoped(request.clone(), DataScope::LegacyUnscoped)
            .await
            .expect("scoped wrapper should delegate");
        let scoped_warm = service
            .execute_query_with_mode_scoped(request, QueryMode::Warm, DataScope::LegacyUnscoped)
            .await
            .expect("scoped warm wrapper should delegate");

        for response in [execute, warm, scoped, scoped_warm] {
            assert_eq!(response.json().get("count"), Some(&JsonValue::from(0)));
        }
    }

    /// The response says how long its request spent committing: nothing for a
    /// read, and no durable wait for a write that returns once applied.
    #[tokio::test]
    async fn query_response_carries_the_commit_timings_of_its_mode() {
        let db = Arc::new(
            HelixDB::open(HelixDbSource::InMemory {
                database: "query-service-commit-timings".to_string(),
            })
            .await
            .expect("writer should open"),
        );
        let service = HelixQueryService::new(db);
        let write = || {
            QueryRequest::write(helix_ast::batch::write_batch().var_as(
                "created",
                g().add_n(
                    "Timed",
                    vec![("rank", helix_ast::value::PropertyInput::from(1_i64))],
                ),
            ))
        };

        let durable = service
            .execute_query(write())
            .await
            .expect("durable write should commit")
            .commit_timings();
        assert!(durable.commit.is_some() && durable.durable.is_some());

        let applied = service
            .execute_query_with_mode(write(), QueryMode::ExecuteWithoutDurableWait)
            .await
            .expect("applied write should commit")
            .commit_timings();
        assert!(applied.commit.is_some());
        assert_eq!(applied.durable, None);

        let read = service
            .execute_query(QueryRequest::read(
                read_batch()
                    .var_as("count", g().n_with_label("Timed").count())
                    .returning(["count"]),
            ))
            .await
            .expect("read should execute");
        assert_eq!(read.json().get("count"), Some(&JsonValue::from(2)));
        assert_eq!(read.commit_timings(), CommitTimings::default());

        let ddl = service
            .execute_query_with_mode(
                QueryRequest::write(helix_ast::batch::write_batch().var_as(
                    "operation",
                    g().create_index_if_not_exists(helix_ast::index::IndexSpec::node_equality(
                        "Timed", "rank",
                    )),
                )),
                QueryMode::ExecuteWithoutDurableWait,
            )
            .await
            .expect("index DDL should execute")
            .commit_timings();
        assert_eq!(ddl.commit, None);
        assert!(ddl.durable.is_some());
    }

    /// Timings never make two otherwise identical responses unequal, while a
    /// different body still does.
    #[test]
    fn query_response_equality_ignores_commit_timings() {
        let untimed = QueryResponse::<Vec<u8>>::encode(
            &ReturnedValues::default(),
            PlannerDiagnostics::default(),
        )
        .expect("empty returns encode");
        let timed = QueryResponse {
            commit_timings: CommitTimings {
                commit: Some(std::time::Duration::from_millis(3)),
                durable: Some(std::time::Duration::from_millis(40)),
                substring: None,
            },
            ..untimed.clone()
        };
        assert_ne!(timed.commit_timings(), untimed.commit_timings());
        assert_eq!(timed, untimed);
        let other_body = QueryResponse {
            body: b"{\"x\":1}".to_vec(),
            ..untimed.clone()
        };
        assert_ne!(other_body, untimed);
    }

    #[tokio::test]
    async fn query_service_rejects_writes_on_reader_handles() {
        let object_store: Arc<dyn slatedb::object_store::ObjectStore> = Arc::new(InMemory::new());
        let _writer = HelixDB::open_with_object_store_for_tests(
            "query-service-reader-mode",
            Arc::clone(&object_store),
        )
        .await
        .expect("writer should initialize storage");
        let reader = HelixDB::open_reader_with_object_store_for_tests(
            "query-service-reader-mode",
            object_store,
        )
        .await
        .expect("reader should open");
        let service = HelixQueryService::new(Arc::new(reader));

        let error = service
            .execute_query(QueryRequest::write(WriteBatch {
                entries: Vec::new(),
                returns: Vec::new(),
            }))
            .await
            .expect_err("reader must reject write requests");

        assert!(matches!(
            error,
            QueryServiceError::Db(HelixDbError::WriterModeRequired { actual: "reader" })
        ));
    }

    #[test]
    fn warm_mode_accepts_read_queries() {
        let query = ValidatedQuery::Read {
            batch: ReadBatch::new(),
            parameters: ParamBindings::default(),
            search_consistency: helix_ast::query::SearchConsistency::Strong,
        };

        query
            .validate_mode(QueryMode::Warm)
            .expect("warm mode accepts read queries");
    }

    #[test]
    fn warm_mode_rejects_write_queries() {
        let query = ValidatedQuery::Write {
            batch: WriteBatch {
                entries: Vec::new(),
                returns: Vec::new(),
            },
            parameters: ParamBindings::default(),
        };
        let err = query
            .validate_mode(QueryMode::Warm)
            .expect_err("warm mode rejects write queries");

        assert!(matches!(err, QueryServiceError::InvalidRequest(_)));
    }

    #[test]
    fn execution_result_serializes_scalars_and_stream_rows() {
        let result = ExecutionResult {
            last: None,
            variables: BTreeMap::new(),
            returns: BTreeMap::from([
                (
                    name("users"),
                    ReturnedValue::Present(ExecutionValue::Scalars(vec![ExecutionScalar::Object(
                        BTreeMap::from([(
                            "name".to_string(),
                            PropertyValue::String("alice".to_string()),
                        )]),
                    )])),
                ),
                (
                    name("rows"),
                    ReturnedValue::Present(ExecutionValue::Stream(vec![{
                        let mut row = ExecutionRow::empty();
                        row.current = Some(ElementRef::Node(7));
                        row.bindings = BTreeMap::from([(name("friend"), ElementRef::Edge(9))]);
                        row
                    }])),
                ),
            ]),
        };

        let response =
            QueryResponse::from_execution_result(result).expect("execution result serializes");

        assert_eq!(
            response.json()["users"][0]["name"],
            JsonValue::from("alice")
        );
        assert_eq!(
            response.json()["rows"][0]["current"]["node"],
            JsonValue::from(7)
        );
        assert_eq!(
            response.json()["rows"][0]["bindings"]["friend"]["edge"],
            JsonValue::from(9)
        );
    }

    #[test]
    fn execution_result_serializes_plain_and_ranked_rows_as_public_elements() {
        let distance = name("$distance");
        let score = name("$score");
        let result = ExecutionResult {
            last: None,
            variables: BTreeMap::new(),
            returns: BTreeMap::from([
                (
                    name("node"),
                    ReturnedValue::Present(ExecutionValue::Stream(vec![row(ElementRef::Node(7))])),
                ),
                (
                    name("ranked_edge"),
                    ReturnedValue::Present(ExecutionValue::Stream(vec![
                        row_with_virtual_properties(
                            ElementRef::Edge(9),
                            RowVirtualProperties::from_one(distance, PropertyValue::F64(0.25)),
                        ),
                    ])),
                ),
                (
                    name("scored_node"),
                    ReturnedValue::Present(ExecutionValue::Stream(vec![
                        row_with_virtual_properties(
                            ElementRef::Node(11),
                            RowVirtualProperties::from_one(score, PropertyValue::F64(1.5)),
                        ),
                    ])),
                ),
            ]),
        };

        let response =
            QueryResponse::from_execution_result(result).expect("execution result serializes");

        assert_eq!(response.json()["node"], serde_json::json!([{ "$id": 7 }]));
        assert_eq!(
            response.json()["ranked_edge"],
            serde_json::json!([{ "$id": 9, "$distance": 0.25 }])
        );
        assert_eq!(
            response.json()["scored_node"],
            serde_json::json!([{ "$id": 11, "$score": 1.5 }])
        );
    }

    #[test]
    fn execution_result_serializes_grep_annotations_on_bare_rows() {
        let matches = PropertyValue::Array(vec![PropertyValue::Object(BTreeMap::from([
            ("start".to_string(), PropertyValue::I64(3)),
            ("end".to_string(), PropertyValue::I64(14)),
            (
                "text".to_string(),
                PropertyValue::String("NCT01234567".to_string()),
            ),
        ]))]);
        let result = ExecutionResult {
            last: None,
            variables: BTreeMap::new(),
            returns: BTreeMap::from([(
                name("hits"),
                ReturnedValue::Present(ExecutionValue::Stream(vec![
                    row_with_virtual_properties(
                        ElementRef::Node(5),
                        RowVirtualProperties::from_one(name("$matches"), matches),
                    ),
                    row_with_virtual_properties(
                        ElementRef::Node(6),
                        RowVirtualProperties::from_one(name("$match_count"), PropertyValue::I64(2)),
                    ),
                ])),
            )]),
        };

        let response =
            QueryResponse::from_execution_result(result).expect("execution result serializes");

        assert_eq!(
            response.json()["hits"],
            serde_json::json!([
                {
                    "$id": 5,
                    "$matches": [{ "start": 3, "end": 14, "text": "NCT01234567" }],
                },
                { "$id": 6, "$match_count": 2 },
            ])
        );
    }

    #[test]
    fn execution_result_serializes_hybrid_annotations_in_sorted_key_order() {
        let fused = [
            ("$score", 1.5),
            ("$rrf_score", 0.03125),
            ("$distance", 0.25),
        ]
        .into_iter()
        .map(|(annotation, value)| (name(annotation), PropertyValue::F64(value)))
        .collect::<RowVirtualProperties>();
        let vector_only =
            RowVirtualProperties::from_one(name("$rrf_score"), PropertyValue::F64(0.015625));
        let result = ExecutionResult {
            last: None,
            variables: BTreeMap::new(),
            returns: BTreeMap::from([(
                name("hits"),
                ReturnedValue::Present(ExecutionValue::Stream(vec![
                    row_with_virtual_properties(ElementRef::Node(3), fused),
                    row_with_virtual_properties(ElementRef::Edge(4), vector_only),
                ])),
            )]),
        };

        let response =
            QueryResponse::from_execution_result(result).expect("execution result serializes");

        assert_eq!(
            std::str::from_utf8(response.json_bytes()).unwrap(),
            r#"{"hits":[{"$distance":0.25,"$id":3,"$rrf_score":0.03125,"$score":1.5},{"$id":4,"$rrf_score":0.015625}]}"#
        );
    }

    #[test]
    fn execution_result_serializes_folded_bool_string_and_property_values() {
        let mut folded_row = ExecutionRow::empty();
        folded_row.current = Some(ElementRef::Edge(11));
        let result = ExecutionResult {
            last: None,
            variables: BTreeMap::new(),
            returns: BTreeMap::from([
                (
                    name("folded"),
                    ReturnedValue::Present(ExecutionValue::FoldedStream(FoldedStream::new(vec![
                        folded_row,
                    ]))),
                ),
                (
                    name("exists"),
                    ReturnedValue::Present(ExecutionValue::Bool(true)),
                ),
                (
                    name("scalars"),
                    ReturnedValue::Present(ExecutionValue::Scalars(vec![
                        ExecutionScalar::String("ready".to_string()),
                        ExecutionScalar::Value(PropertyValue::I64(7)),
                    ])),
                ),
            ]),
        };

        let response = QueryResponse::from_execution_result(result).expect("values serialize");

        assert_eq!(
            response.json()["folded"],
            serde_json::json!([{ "$id": 11 }])
        );
        assert_eq!(response.json()["exists"], JsonValue::Bool(true));
        assert_eq!(response.json()["scalars"], serde_json::json!(["ready", 7]));
    }

    #[test]
    fn query_service_errors_classify_conflicts_and_preserve_db_errors() {
        let conflict = QueryServiceError::Db(HelixDbError::TransactionConflict(
            "retry request".to_string(),
        ));
        assert!(conflict.is_transaction_conflict());
        assert!(matches!(
            HelixDbError::from(conflict),
            HelixDbError::TransactionConflict(_)
        ));

        let invalid = QueryServiceError::InvalidRequest("bad request".to_string());
        assert!(!invalid.is_transaction_conflict());
        assert!(matches!(
            HelixDbError::from(invalid),
            HelixDbError::Query(message) if message.contains("invalid request")
        ));

        let planner = QueryServiceError::Planner(
            helix_planner::error::PlannerError::UnsupportedEdgeAllTarget,
        );
        let expected_message = planner.to_string();
        let converted = HelixDbError::from(planner);
        assert!(matches!(
            converted,
            HelixDbError::Planner(helix_planner::error::PlannerError::UnsupportedEdgeAllTarget)
        ));
        assert_eq!(
            converted.error_code(),
            helix_ast::error_code::QueryErrorCode::UnsupportedEdgeAllTarget
        );
        assert_eq!(converted.to_string(), expected_message);

        let json = QueryResponse::<JsonValue>::encode(
            &unrenderable_datetime_result().returns,
            PlannerDiagnostics::default(),
        )
        .expect_err("invalid datetime should fail JSON conversion");
        assert!(matches!(json, QueryServiceError::JsonSerialize(_)));
        assert!(matches!(HelixDbError::from(json), HelixDbError::Query(_)));
        let bytes = QueryResponse::from_execution_result(unrenderable_datetime_result())
            .expect_err("invalid datetime should fail JSON encoding");
        assert!(matches!(bytes, QueryServiceError::JsonSerialize(_)));
        assert!(matches!(HelixDbError::from(bytes), HelixDbError::Query(_)));

        let decode = simd_json::from_reader::<_, u8>("not-json".as_bytes())
            .expect_err("invalid JSON should fail");
        assert!(matches!(
            HelixDbError::from(QueryServiceError::Serialize(decode)),
            HelixDbError::Query(_)
        ));
    }

    #[test]
    fn query_failure_classes_cover_every_service_error() {
        let json_error = QueryResponse::<JsonValue>::encode(
            &unrenderable_datetime_result().returns,
            PlannerDiagnostics::default(),
        )
        .expect_err("invalid datetime should fail JSON conversion");
        let QueryServiceError::JsonSerialize(json_error) = json_error else {
            panic!("datetime overflow should be a JSON serialization failure");
        };
        let decode_error = simd_json::from_reader::<_, u8>("not-json".as_bytes())
            .expect_err("invalid JSON should fail");
        let cases = [
            (
                QueryServiceError::Db(HelixDbError::WriterFencedCommitOutcomeUnknown),
                QueryFailureClass::CommitOutcomeUnknown,
            ),
            (
                QueryServiceError::Db(HelixDbError::TransactionConflict("retry".to_owned())),
                QueryFailureClass::Conflict,
            ),
            (
                QueryServiceError::InvalidRequest("bad request".to_owned()),
                QueryFailureClass::InvalidRequest,
            ),
            (
                QueryServiceError::Planner(
                    helix_planner::error::PlannerError::UnsupportedEdgeAllTarget,
                ),
                QueryFailureClass::Planning,
            ),
            (
                QueryServiceError::Db(HelixDbError::Planner(
                    helix_planner::error::PlannerError::UnsupportedEdgeAllTarget,
                )),
                QueryFailureClass::Planning,
            ),
            (
                QueryServiceError::Db(HelixDbError::ActiveTextMutationLimitExceeded {
                    resource: crate::error::ActiveTextMutationResource::Entities,
                    observed: 513,
                    limit: 512,
                }),
                QueryFailureClass::InvalidRequest,
            ),
            (
                QueryServiceError::Db(HelixDbError::WriterModeRequired { actual: "reader" }),
                QueryFailureClass::Unavailable,
            ),
            (
                QueryServiceError::Db(HelixDbError::Query("execution".to_owned())),
                QueryFailureClass::Internal,
            ),
            (
                QueryServiceError::Db(HelixDbError::IndexNotFound("documents".to_owned())),
                QueryFailureClass::NotFound,
            ),
            (
                QueryServiceError::Db(HelixDbError::UniqueConstraintViolation {
                    element: crate::error::ElementKind::Node,
                    label: "User".to_owned(),
                    property: "email".to_owned(),
                    value: "\"taken@example.com\"".to_owned(),
                    existing_id: 1,
                    attempted_id: 2,
                }),
                QueryFailureClass::StateConflict,
            ),
            (
                QueryServiceError::Db(HelixDbError::UnboundParameter {
                    used_as: crate::error::ParameterUse::Value,
                    name: "ids".to_owned(),
                }),
                QueryFailureClass::InvalidRequest,
            ),
            (
                QueryServiceError::JsonSerialize(json_error),
                QueryFailureClass::Internal,
            ),
            (
                QueryServiceError::Serialize(decode_error),
                QueryFailureClass::Internal,
            ),
        ];

        for (error, expected) in cases {
            assert_eq!(error.classify(), expected, "{error}");
        }
    }

    #[test]
    fn cypher_observations_record_a_redacted_shape() {
        let mut request = crate::cypher::Request::new(
            "CREATE (p:Person {name:'Ada', age:36}) RETURN p.name, $id",
        );
        request.query_name = Some("create_person".to_owned());
        let observation =
            QueryObservation::capture_cypher(&request.compile().unwrap(), Default::default())
                .unwrap();
        assert_eq!(
            observation.raw_query.to_string(),
            r#"{"cypher":"CREATE ( p : Person { name : ? , age : ? } ) RETURN p . name , $id"}"#
        );
        assert_eq!(observation.query_type, query::QueryType::Write);
        assert_eq!(
            observation.name,
            Some(query::QueryName::new("create_person").unwrap())
        );
    }

    #[test]
    fn cypher_failures_classify_like_their_transport_status() {
        use crate::cypher::Error;
        use helix_planner::relational::QueryError;

        let cases = [
            (
                Error::Query(QueryError::compile("syntax_error", "unexpected", "bad")),
                QueryFailureClass::InvalidRequest,
            ),
            (
                Error::Query(QueryError::runtime(
                    "arithmetic_error",
                    "division_by_zero",
                    "x",
                )),
                QueryFailureClass::InvalidRequest,
            ),
            (
                Error::Query(QueryError::runtime("resource_limit", "memory_limit", "x")),
                QueryFailureClass::ResourceLimit,
            ),
            (
                Error::Query(QueryError::compile(
                    "access_mode_error",
                    "writer_required",
                    "x",
                )),
                QueryFailureClass::Unavailable,
            ),
            (
                Error::Storage(HelixDbError::UniqueConstraintViolation {
                    element: crate::error::ElementKind::Node,
                    label: "User".to_owned(),
                    property: "email".to_owned(),
                    value: "\"taken@example.com\"".to_owned(),
                    existing_id: 1,
                    attempted_id: 2,
                }),
                QueryFailureClass::StateConflict,
            ),
            (
                Error::Query(QueryError::compile(
                    "internal_planner_error",
                    "invariant",
                    "x",
                )),
                QueryFailureClass::Planning,
            ),
            (
                Error::Storage(HelixDbError::WriterFencedCommitOutcomeUnknown),
                QueryFailureClass::CommitOutcomeUnknown,
            ),
            (
                Error::Storage(HelixDbError::TransactionConflict("retry".to_owned())),
                QueryFailureClass::Conflict,
            ),
            (
                Error::Json(serde_json::from_str::<u8>("x").unwrap_err()),
                QueryFailureClass::Internal,
            ),
        ];
        for (error, expected) in cases {
            assert_eq!(cypher_failure_class(&error), expected, "{error}");
        }
    }

    #[test]
    fn query_failure_classes_map_to_telemetry_error_types() {
        use query::QueryErrorType as Type;
        let cases = [
            (QueryFailureClass::InvalidRequest, Type::InvalidRequest),
            (QueryFailureClass::NotFound, Type::InvalidRequest),
            (QueryFailureClass::Planning, Type::Planning),
            (QueryFailureClass::Conflict, Type::Conflict),
            (QueryFailureClass::StateConflict, Type::Conflict),
            (QueryFailureClass::Backpressure, Type::Conflict),
            (QueryFailureClass::ResourceLimit, Type::Execution),
            (QueryFailureClass::Timeout, Type::Execution),
            (QueryFailureClass::Unavailable, Type::Execution),
            (QueryFailureClass::CommitOutcomeUnknown, Type::Execution),
            (QueryFailureClass::Internal, Type::Execution),
        ];

        let mut messages = std::collections::BTreeSet::new();
        for (class, expected) in cases {
            let error = telemetry_error(class);
            assert_eq!(error.error_type, expected, "{class:?}");
            assert!(
                messages.insert(error.message),
                "{class:?} has its own message"
            );
        }
    }

    #[test]
    fn active_text_limit_telemetry_is_invalid_request() {
        let error = QueryServiceError::Db(HelixDbError::ActiveTextMutationLimitExceeded {
            resource: crate::error::ActiveTextMutationResource::Entities,
            observed: 513,
            limit: 512,
        });
        assert_eq!(
            telemetry_error(error.classify()).error_type,
            query::QueryErrorType::InvalidRequest
        );
        assert!(!error.is_commit_outcome_unknown());
        assert!(!error.is_transaction_conflict());
    }

    #[test]
    fn query_observation_excludes_runtime_parameters_and_maps_failures() {
        let request = QueryRequest::read(read_batch().var_as(
            "users",
            g().n_with_label_where("User", Predicate::eq("email", "secret@example.com")),
        ))
        .with_parameter_value("secret", QueryValue::String("do-not-send".to_owned()));
        let observation =
            QueryObservation::capture(&request, Default::default()).expect("canonical query");
        let raw_query = observation.raw_query.to_string();
        assert!(!raw_query.contains("secret"));
        assert!(!raw_query.contains("do-not-send"));
        assert!(!raw_query.contains("secret@example.com"));
        assert!(raw_query.contains("\"property\":\"email\""));
        assert_eq!(observation.query_type, query::QueryType::Read);

        assert_eq!(
            telemetry_error(QueryServiceError::InvalidRequest("invalid".to_owned()).classify())
                .error_type,
            query::QueryErrorType::InvalidRequest
        );
        assert_eq!(
            telemetry_error(
                QueryServiceError::Db(HelixDbError::TransactionConflict("conflict".to_owned()))
                    .classify()
            )
            .error_type,
            query::QueryErrorType::Conflict
        );
        let invalid_vector_inputs = [
            HelixDbError::InvalidVector(
                crate::search::vector::VectorValidationError::DimensionMismatch(
                    crate::search::vector::VectorDimensionMismatch {
                        expected: 3,
                        actual: 2,
                    },
                ),
            ),
            HelixDbError::InvalidVector(
                crate::search::vector::VectorValidationError::NonFiniteComponent { index: 1 },
            ),
            HelixDbError::InvalidVector(
                crate::search::vector::VectorValidationError::ComponentMagnitudeExceeded {
                    metric: crate::search::vector::VectorDistanceMetric::Manhattan,
                    dimension: 3,
                    component_index: 1,
                    observed_magnitude: 4.0,
                    inclusive_maximum: 3.0,
                },
            ),
            HelixDbError::InvalidVector(
                crate::search::vector::VectorValidationError::ZeroNormCosineVector,
            ),
        ];
        for error in invalid_vector_inputs {
            assert_eq!(
                telemetry_error(QueryServiceError::Db(error).classify()).error_type,
                query::QueryErrorType::InvalidRequest
            );
        }
        assert_eq!(
            telemetry_error(
                QueryServiceError::Db(HelixDbError::InvalidVectorItem(
                    crate::search::vector::VectorItemDecodeError::HeaderMismatch
                ))
                .classify()
            )
            .error_type,
            query::QueryErrorType::Execution
        );
        assert_eq!(
            telemetry_error(
                QueryServiceError::Db(HelixDbError::Query("execution".to_owned())).classify()
            )
            .error_type,
            query::QueryErrorType::Execution
        );

        let failed = observation.event(
            Some(
                QueryServiceError::Db(HelixDbError::UniqueConstraintViolation {
                    element: crate::error::ElementKind::Node,
                    label: "User".to_owned(),
                    property: "email".to_owned(),
                    value: "\"secret@example.com\"".to_owned(),
                    existing_id: 1,
                    attempted_id: 2,
                })
                .classify(),
            ),
            None,
            std::time::Duration::from_micros(1),
        );
        let encoded = serde_json::to_string(
            &failed
                .into_telemetry()
                .expect("failed telemetry event")
                .properties,
        )
        .expect("telemetry JSON");
        assert!(!encoded.contains("secret@example.com"));
        assert!(encoded.contains("query conflicted with the database state"));

        // A strong read search rejected by backpressure is bucketed with
        // conflicts but not described as one.
        let rejected = QueryObservation::capture(&request, Default::default())
            .expect("canonical query")
            .event(
                Some(
                    QueryServiceError::Db(HelixDbError::IndexBackpressure {
                        scope: DataScope::LegacyUnscoped,
                        index_id: 4,
                        resource: crate::error::IndexBackpressureResource::SuppressedSearchResults,
                        requested: 810,
                        limit: 800,
                    })
                    .classify(),
                ),
                None,
                std::time::Duration::from_micros(1),
            );
        let query::QueryOutcome::Failed { errors } = &rejected.outcome else {
            panic!("a rejected query fails");
        };
        assert_eq!(
            errors.as_slice(),
            [query::QueryError {
                error_type: query::QueryErrorType::Conflict,
                message: "query was rejected by index backpressure".to_owned(),
            }]
        );
    }
}
