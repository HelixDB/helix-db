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
    /// [`Self::execute_query_with_mode_scoped_controlled`] when execution must be tenant-scoped.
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
/// their public `$distance` or `$score` field, and grep adds `$match_count`
/// and `$matches`. Rows with explicitly visible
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
mod tests;
