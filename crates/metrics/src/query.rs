//! Privacy-safe query telemetry for server and embedded Helix runtimes.

use serde::Serialize;
use serde_json::Value;
use thiserror::Error;
use uuid::{Uuid, Version};

use crate::{attribution, telemetry};

#[cfg(test)]
mod oracle;
mod redact;
pub mod transport;

const MAX_CONTEXT_ID_BYTES: usize = 64;
const MAX_USER_AGENT_BYTES: usize = 64;
/// The most arrays and objects a canonical query may nest: `serde_json`
/// readers stop at 128 open containers, and the old pipeline re-parsed the
/// bare query, so one it could not read back is not sent. Only the bare query
/// is guaranteed to read back: an event and envelope add four more levels.
const MAX_CANONICAL_NESTING: usize = 127;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ValidationError {
    #[error("{0} cannot be empty")]
    Empty(&'static str),
    #[error(
        "{0} must be at most {MAX_CONTEXT_ID_BYTES} bytes with no control characters or surrounding whitespace"
    )]
    InvalidContextId(&'static str),
    #[error("installation_id must be a UUIDv4")]
    InvalidInstallationId,
    #[error("raw_query must be valid JSON")]
    InvalidRawQuery,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ClusterId(String);

impl ClusterId {
    pub fn new(value: impl Into<String>) -> Result<Self, ValidationError> {
        context_id(value, "cluster_id").map(Self)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TenantId(String);

impl TenantId {
    pub fn new(value: impl Into<String>) -> Result<Self, ValidationError> {
        context_id(value, "tenant_id").map(Self)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// First product token of a request's `User-Agent`, such as
/// `helix-foundry/0.1.3` or `python-httpx/0.27.0`. Later tokens and comments,
/// which can describe the caller's OS or device, are dropped.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UserAgent(String);

impl UserAgent {
    /// Keeps the first token, cut to 64 bytes. A header with no token or
    /// with a non-ASCII or control byte in it gives `None`.
    ///
    /// ```
    /// use helix_metrics::query::UserAgent;
    ///
    /// let product = |header| UserAgent::from_header(header).map(|agent| agent.as_str().to_owned());
    /// assert_eq!(product("helix-foundry/0.1.3").as_deref(), Some("helix-foundry/0.1.3"));
    /// assert_eq!(product("Mozilla/5.0 (Macintosh; Intel Mac OS X)").as_deref(), Some("Mozilla/5.0"));
    /// assert_eq!(product("  "), None);
    /// assert_eq!(product("caf\u{e9}/1"), None);
    /// ```
    #[must_use]
    pub fn from_header(value: &str) -> Option<Self> {
        let token = value.split_ascii_whitespace().next()?;
        let token = token.get(..MAX_USER_AGENT_BYTES).unwrap_or(token);
        token
            .bytes()
            .all(|byte| byte.is_ascii_graphic())
            .then(|| Self(token.to_owned()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// What a transport knows about the request a query arrived in. Neither
/// value affects execution; both are only reported.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RequestContext {
    /// From the `x-helix-tenant-id` header.
    pub tenant_id: Option<TenantId>,
    /// From the `User-Agent` header.
    pub user_agent: Option<UserAgent>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InstallationId(Uuid);

impl InstallationId {
    #[must_use]
    pub fn now() -> Self {
        Self(Uuid::new_v4())
    }

    pub fn parse(value: &str) -> Result<Self, ValidationError> {
        let value = Uuid::parse_str(value).map_err(|_| ValidationError::InvalidInstallationId)?;
        if value.get_version() != Some(Version::Random) {
            return Err(ValidationError::InvalidInstallationId);
        }
        Ok(Self(value))
    }
}

impl core::fmt::Display for InstallationId {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        self.0.fmt(formatter)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UserId(String);

impl UserId {
    pub fn new(value: impl Into<String>) -> Result<Self, ValidationError> {
        non_empty(value, "user_id").map(Self)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OssIdentity {
    installation_id: InstallationId,
    user_id: Option<UserId>,
}

impl OssIdentity {
    #[must_use]
    pub const fn new(installation_id: InstallationId, user_id: Option<UserId>) -> Self {
        Self {
            installation_id,
            user_id,
        }
    }

    #[must_use]
    pub const fn installation_id(&self) -> InstallationId {
        self.installation_id
    }

    #[must_use]
    pub fn user_id(&self) -> Option<&UserId> {
        self.user_id.as_ref()
    }

    pub(crate) fn client_info(
        &self,
        version: &str,
        attribution: &attribution::Attribution,
    ) -> Result<telemetry::ClientInfo, telemetry::TelemetryError> {
        telemetry::ClientInfo::new(
            version,
            self.installation_id.to_string(),
            self.user_id.as_ref().map(|user_id| user_id.0.clone()),
            attribution,
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryName(String);

impl QueryName {
    pub fn new(value: impl Into<String>) -> Result<Self, ValidationError> {
        non_empty(value, "query name").map(Self)
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A query AST as telemetry reports it: JSON with every object's keys sorted,
/// nested at most [`MAX_CANONICAL_NESTING`] arrays and objects deep.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CanonicalQuery(Value);

impl CanonicalQuery {
    /// Parses a canonical query JSON string.
    ///
    /// ```
    /// use helix_metrics::query::CanonicalQuery;
    ///
    /// assert!(CanonicalQuery::new(r#"{"queries":[],"returns":[]}"#).is_ok());
    /// assert!(CanonicalQuery::new("not-json").is_err());
    /// assert!(CanonicalQuery::new(" ").is_err());
    /// ```
    pub fn new(value: &str) -> Result<Self, ValidationError> {
        if value.trim().is_empty() {
            return Err(ValidationError::Empty("raw_query"));
        }
        serde_json::from_str(value)
            .map(Self)
            .map_err(|_| ValidationError::InvalidRawQuery)
    }

    /// Serializes a query AST after replacing every literal property value
    /// with its stable value kind, in one pass that never visits a literal.
    ///
    /// Identifiers, operations, and parameter references are preserved, while
    /// strings, vectors, bytes, and other request literals cannot enter
    /// telemetry. A literal is any one-key object, or externally tagged enum
    /// variant, named after a `PropertyValue` kind (`string`, `f32_array`,
    /// `object`, ...); it becomes `{"redacted_property_value": "<kind>"}`.
    ///
    /// ```
    /// use helix_metrics::query::CanonicalQuery;
    ///
    /// let query = serde_json::json!({
    ///     "has": {"property": "email", "value": {"string": "ada@example.com"}},
    ///     "near": {"f32_array": [0.1, 0.2]},
    /// });
    /// assert_eq!(
    ///     CanonicalQuery::from_telemetry_serializable(&query).unwrap().to_string(),
    ///     r#"{"has":{"property":"email","value":{"redacted_property_value":"string"}},"near":{"redacted_property_value":"f32_array"}}"#,
    /// );
    /// ```
    pub fn from_telemetry_serializable<T>(value: &T) -> Result<Self, ValidationError>
    where
        T: Serialize,
    {
        value
            .serialize(redact::Redactor)
            .map_err(|_| ValidationError::InvalidRawQuery)
            .and_then(Self::readable)
    }

    /// Accepts `value` only when `serde_json::from_str` could read it back,
    /// that is, nested at most [`MAX_CANONICAL_NESTING`] containers deep.
    /// Redacted literals are already replaced, so their payloads never count.
    fn readable(value: Value) -> Result<Self, ValidationError> {
        // An explicit stack, not recursion or an iterator chain: requests may
        // nest about 255 levels, and the walk must stop at the first level
        // past the limit.
        let mut pending = vec![(&value, 0_usize)];
        while let Some((node, enclosing)) = pending.pop() {
            match node {
                Value::Array(_) | Value::Object(_) if enclosing == MAX_CANONICAL_NESTING => {
                    return Err(ValidationError::InvalidRawQuery);
                }
                Value::Array(items) => {
                    pending.extend(items.iter().map(|item| (item, enclosing + 1)));
                }
                Value::Object(entries) => {
                    pending.extend(entries.values().map(|entry| (entry, enclosing + 1)));
                }
                Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
            }
        }
        Ok(Self(value))
    }
}

/// The compact JSON telemetry sends.
impl core::fmt::Display for CanonicalQuery {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        core::fmt::Display::fmt(&self.0, formatter)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryType {
    Read,
    Write,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryErrorType {
    InvalidRequest,
    Planning,
    Execution,
    Conflict,
    Internal,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct QueryError {
    #[serde(rename = "type")]
    pub error_type: QueryErrorType,
    pub message: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryWarningType {
    MissingIndex,
    DeepHops,
    UnboundedScan,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct QueryWarning {
    #[serde(rename = "type")]
    pub warning_type: QueryWarningType,
    pub message: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum QueryOutcome {
    Succeeded { warnings: Vec<QueryWarning> },
    Failed { errors: Vec<QueryError> },
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueryEvent {
    pub event_id: String,
    pub occurred_at: String,
    pub name: Option<QueryName>,
    pub raw_query: CanonicalQuery,
    pub query_type: QueryType,
    pub latency_micros: u64,
    pub context: RequestContext,
    pub outcome: QueryOutcome,
    pub planner_diagnostics: Option<Value>,
}

impl QueryEvent {
    #[must_use]
    pub fn now(
        name: Option<QueryName>,
        raw_query: CanonicalQuery,
        query_type: QueryType,
        latency_micros: u64,
        context: RequestContext,
        outcome: QueryOutcome,
        planner_diagnostics: Option<Value>,
    ) -> Self {
        Self {
            event_id: Uuid::now_v7().to_string(),
            occurred_at: telemetry::timestamp_now(),
            name,
            raw_query,
            query_type,
            latency_micros,
            context,
            outcome,
            planner_diagnostics,
        }
    }

    pub fn into_telemetry(self) -> Result<telemetry::Event, telemetry::TelemetryError> {
        self.into_telemetry_with_cluster(None)
    }

    /// Converts to a `query.execute` event, moving every field into its
    /// properties without copying the canonical query.
    ///
    /// An event over the properties limit is still sent so it is counted:
    /// planner diagnostics are dropped first, then the canonical query is
    /// replaced by `{"omitted":"too_large"}`.
    pub(crate) fn into_telemetry_with_cluster(
        self,
        cluster_id: Option<&ClusterId>,
    ) -> Result<telemetry::Event, telemetry::TelemetryError> {
        let properties = [
            (
                "cluster_id",
                cluster_id.map(|cluster_id| Value::from(cluster_id.as_str())),
            ),
            (
                "tenant_id",
                self.context
                    .tenant_id
                    .map(|tenant_id| Value::from(tenant_id.0)),
            ),
            (
                "user_agent",
                self.context
                    .user_agent
                    .map(|user_agent| Value::from(user_agent.0)),
            ),
            ("query_name", self.name.map(|name| Value::from(name.0))),
            ("canonical_query", Some(self.raw_query.0)),
            ("query_type", Some(serde_json::to_value(self.query_type)?)),
            ("latency_micros", Some(Value::from(self.latency_micros))),
            ("outcome", Some(serde_json::to_value(self.outcome)?)),
            ("planner_diagnostics", self.planner_diagnostics),
        ]
        .into_iter()
        .filter_map(|(key, value)| Some((key.to_owned(), value?)))
        .collect::<serde_json::Map<_, _>>();
        let mut event = telemetry::Event {
            event_id: self.event_id,
            name: "query.execute".to_owned(),
            occurred_at: self.occurred_at,
            properties: Value::Object(properties),
        };
        let degradations: [fn(&mut serde_json::Map<String, Value>); 2] = [
            |properties| {
                properties.remove("planner_diagnostics");
            },
            |properties| {
                properties.insert(
                    "canonical_query".to_owned(),
                    serde_json::json!({"omitted": "too_large"}),
                );
            },
        ];
        for degrade in degradations {
            let result = event.validate();
            if !matches!(result, Err(telemetry::TelemetryError::PropertiesTooLarge)) {
                return result.map(|()| event);
            }
            let Value::Object(properties) = &mut event.properties else {
                unreachable!("query event properties are built as an object");
            };
            degrade(properties);
        }
        event.validate().map(|()| event)
    }
}

pub(crate) fn context_id(
    value: impl Into<String>,
    name: &'static str,
) -> Result<String, ValidationError> {
    let value = non_empty(value, name)?;
    if value.len() > MAX_CONTEXT_ID_BYTES
        || value.trim() != value
        || value.chars().any(char::is_control)
    {
        return Err(ValidationError::InvalidContextId(name));
    }
    Ok(value)
}

fn non_empty(value: impl Into<String>, name: &'static str) -> Result<String, ValidationError> {
    let value = value.into();
    if value.trim().is_empty() {
        return Err(ValidationError::Empty(name));
    }
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query_event() -> telemetry::Event {
        QueryEvent {
            event_id: "018f6f1e-0000-7000-8000-000000000001".to_owned(),
            occurred_at: "2026-07-28T12:00:00Z".to_owned(),
            name: Some(QueryName::new("find_users").expect("query name")),
            raw_query: CanonicalQuery::new(r#"{"queries":[],"returns":["users"]}"#).expect("query"),
            query_type: QueryType::Read,
            latency_micros: 42,
            context: RequestContext {
                tenant_id: Some(TenantId::new("tenant-1").expect("tenant ID")),
                user_agent: UserAgent::from_header("helix-foundry/0.1.3 (linux)"),
            },
            outcome: QueryOutcome::Succeeded {
                warnings: Vec::new(),
            },
            planner_diagnostics: Some(serde_json::json!({
                "statistics": {"total_operators": 1},
                "insights": []
            })),
        }
        .into_telemetry_with_cluster(Some(&ClusterId::new("cluster-1").expect("cluster ID")))
        .expect("telemetry event")
    }

    #[test]
    fn query_event_properties_are_exact_and_private() {
        let event = query_event();
        assert_eq!(
            serde_json::to_string(&event).expect("encode event"),
            r#"{"event_id":"018f6f1e-0000-7000-8000-000000000001","name":"query.execute","occurred_at":"2026-07-28T12:00:00Z","properties":{"canonical_query":{"queries":[],"returns":["users"]},"cluster_id":"cluster-1","latency_micros":42,"outcome":{"status":"succeeded","warnings":[]},"planner_diagnostics":{"insights":[],"statistics":{"total_operators":1}},"query_name":"find_users","query_type":"read","tenant_id":"tenant-1","user_agent":"helix-foundry/0.1.3"}}"#
        );
        let encoded = serde_json::to_string(&event.properties).expect("properties");
        for sensitive in ["parameters", "embeddings", "email", "returned_rows"] {
            assert!(!encoded.contains(sensitive));
        }
    }

    #[test]
    fn telemetry_canonical_query_redacts_literals_but_preserves_structure() {
        let query = serde_json::json!({
            "steps": [
                {"eq": {
                    "left": {"property": "email"},
                    "right": {"constant": {"string": "secret@example.com"}}
                }},
                {"has": {
                    "property": "phone",
                    "value": {"string": "+44 1234"}
                }},
                {"vector_search": {
                    "query_vector": {"value": {"f32_array": [0.1, 0.2]}},
                    "tenant_value": {"expr": {"param": "tenant"}}
                }}
            ]
        });
        let canonical = CanonicalQuery::from_telemetry_serializable(&query)
            .expect("telemetry-safe query")
            .to_string();

        assert_eq!(
            canonical,
            r#"{"steps":[{"eq":{"left":{"property":"email"},"right":{"constant":{"redacted_property_value":"string"}}}},{"has":{"property":"phone","value":{"redacted_property_value":"string"}}},{"vector_search":{"query_vector":{"value":{"redacted_property_value":"f32_array"}},"tenant_value":{"expr":{"param":"tenant"}}}}]}"#
        );
        assert!(!canonical.contains("secret@example.com"));
        assert!(!canonical.contains("+44 1234"));
        assert!(!canonical.contains("0.1"));
    }

    #[test]
    fn exact_server_query_envelope_is_stable() {
        let client = telemetry::ClientInfo {
            version: "1.2.3".to_owned(),
            os: "darwin".to_owned(),
            arch: "arm64".to_owned(),
            installation_id: "installation-1".to_owned(),
            user_id: None,
            session_id: None,
            environment: None,
            project_id: None,
            deployment_id: None,
        };
        let envelope = telemetry::Envelope::with_sent_at(
            telemetry::Source::Server,
            "2026-07-28T12:00:01Z",
            client,
            vec![query_event()],
        )
        .expect("query envelope");
        assert_eq!(
            String::from_utf8(envelope.to_vec().expect("encode envelope")).expect("UTF-8"),
            r#"{"schema_version":1,"source":"helix-server","sent_at":"2026-07-28T12:00:01Z","client":{"version":"1.2.3","os":"darwin","arch":"arm64","installation_id":"installation-1"},"events":[{"event_id":"018f6f1e-0000-7000-8000-000000000001","name":"query.execute","occurred_at":"2026-07-28T12:00:00Z","properties":{"canonical_query":{"queries":[],"returns":["users"]},"cluster_id":"cluster-1","latency_micros":42,"outcome":{"status":"succeeded","warnings":[]},"planner_diagnostics":{"insights":[],"statistics":{"total_operators":1}},"query_name":"find_users","query_type":"read","tenant_id":"tenant-1","user_agent":"helix-foundry/0.1.3"}}]}"#
        );
    }

    #[test]
    fn exact_embedded_query_envelope_omits_transport_tenant() {
        let event = QueryEvent {
            event_id: "018f6f1e-0000-7000-8000-000000000001".to_owned(),
            occurred_at: "2026-07-28T12:00:00Z".to_owned(),
            name: None,
            raw_query: CanonicalQuery::new(r#"{"queries":[],"returns":[]}"#).expect("query"),
            query_type: QueryType::Read,
            latency_micros: 7,
            context: RequestContext::default(),
            outcome: QueryOutcome::Succeeded {
                warnings: Vec::new(),
            },
            planner_diagnostics: None,
        }
        .into_telemetry_with_cluster(Some(&ClusterId::new("cluster-1").expect("cluster ID")))
        .expect("telemetry event");
        let envelope = telemetry::Envelope::with_sent_at(
            telemetry::Source::Embedded,
            "2026-07-28T12:00:01Z",
            telemetry::ClientInfo {
                version: "1.2.3".to_owned(),
                os: "darwin".to_owned(),
                arch: "arm64".to_owned(),
                installation_id: "installation-1".to_owned(),
                user_id: None,
                session_id: None,
                environment: None,
                project_id: None,
                deployment_id: None,
            },
            vec![event],
        )
        .expect("query envelope");
        assert_eq!(
            String::from_utf8(envelope.to_vec().expect("encode envelope")).expect("UTF-8"),
            r#"{"schema_version":1,"source":"helix-embedded","sent_at":"2026-07-28T12:00:01Z","client":{"version":"1.2.3","os":"darwin","arch":"arm64","installation_id":"installation-1"},"events":[{"event_id":"018f6f1e-0000-7000-8000-000000000001","name":"query.execute","occurred_at":"2026-07-28T12:00:00Z","properties":{"canonical_query":{"queries":[],"returns":[]},"cluster_id":"cluster-1","latency_micros":7,"outcome":{"status":"succeeded","warnings":[]},"query_type":"read"}}]}"#
        );
    }

    fn oversized_event(
        name: &str,
        raw_query: CanonicalQuery,
        planner_diagnostics: Option<Value>,
    ) -> QueryEvent {
        QueryEvent {
            event_id: "018f6f1e-0000-7000-8000-000000000001".to_owned(),
            occurred_at: "2026-07-28T12:00:00Z".to_owned(),
            name: Some(QueryName::new(name).expect("query name")),
            raw_query,
            query_type: QueryType::Write,
            latency_micros: 9,
            context: RequestContext::default(),
            outcome: QueryOutcome::Succeeded {
                warnings: Vec::new(),
            },
            planner_diagnostics,
        }
    }

    #[test]
    fn oversized_events_drop_diagnostics_then_the_query_but_are_still_sent() {
        let small = || CanonicalQuery::new(r#"{"queries":[]}"#).expect("query");
        let large = || {
            CanonicalQuery::new(
                &serde_json::json!({"queries": "q".repeat(telemetry::MAX_PROPERTIES_BYTES)})
                    .to_string(),
            )
            .expect("query")
        };
        let diagnostics =
            serde_json::json!({"insights": "d".repeat(telemetry::MAX_PROPERTIES_BYTES)});

        let without_diagnostics = oversized_event("q", small(), Some(diagnostics.clone()))
            .into_telemetry()
            .expect("diagnostics dropped");
        assert_eq!(
            without_diagnostics.properties.get("planner_diagnostics"),
            None
        );
        assert_eq!(
            without_diagnostics.properties["canonical_query"],
            serde_json::json!({"queries": []})
        );

        let without_query = oversized_event("q", large(), Some(diagnostics))
            .into_telemetry()
            .expect("query omitted");
        assert_eq!(without_query.properties.get("planner_diagnostics"), None);
        assert_eq!(
            without_query.properties["canonical_query"],
            serde_json::json!({"omitted": "too_large"})
        );
        assert_eq!(without_query.properties["query_name"], "q");
        assert_eq!(without_query.properties["latency_micros"], 9);
        assert_eq!(
            without_query.event_id,
            "018f6f1e-0000-7000-8000-000000000001"
        );

        assert!(matches!(
            oversized_event(&"n".repeat(telemetry::MAX_PROPERTIES_BYTES), small(), None)
                .into_telemetry(),
            Err(telemetry::TelemetryError::PropertiesTooLarge)
        ));
    }

    #[test]
    fn user_agent_keeps_one_bounded_ascii_token() {
        let product = |header: &str| UserAgent::from_header(header).map(|agent| agent.0);
        assert_eq!(
            product("\tpython-httpx/0.27.0  extra").as_deref(),
            Some("python-httpx/0.27.0")
        );
        assert_eq!(
            product(&format!("{}/1", "a".repeat(100))),
            Some("a".repeat(MAX_USER_AGENT_BYTES))
        );
        for rejected in [
            "",
            "\t \n",
            "tool\u{1}/1",
            "tool\u{7f}/1",
            "\u{e9}t\u{e9}/1",
        ] {
            assert_eq!(product(rejected), None, "{rejected:?}");
        }
    }

    #[test]
    fn telemetry_context_ids_reject_ambiguous_values() {
        assert!(matches!(
            ClusterId::new(" cluster-1"),
            Err(ValidationError::InvalidContextId("cluster_id"))
        ));
        assert!(matches!(
            TenantId::new("tenant\n1"),
            Err(ValidationError::InvalidContextId("tenant_id"))
        ));
        assert!(matches!(
            TenantId::new("x".repeat(MAX_CONTEXT_ID_BYTES + 1)),
            Err(ValidationError::InvalidContextId("tenant_id"))
        ));
    }

    /// `levels` arrays nested around `leaf`.
    pub(super) fn nested(levels: usize, leaf: Value) -> Value {
        (0..levels).fold(leaf, |inner, _| Value::Array(vec![inner]))
    }

    #[test]
    fn canonical_queries_nest_only_as_deep_as_serde_json_reads() {
        let readable = |value: &Value| serde_json::from_str::<Value>(&value.to_string()).is_ok();
        for levels in [
            1,
            MAX_CANONICAL_NESTING - 1,
            MAX_CANONICAL_NESTING,
            MAX_CANONICAL_NESTING + 1,
            255,
        ] {
            // Each value opens exactly `levels` containers; the last one's
            // leaf object holds two of them, so it needs two fewer arrays.
            let values = [
                nested(levels, Value::from(1)),
                nested(levels - 1, serde_json::json!({})),
            ];
            let with_sibling = levels
                .checked_sub(2)
                .map(|arrays| nested(arrays, serde_json::json!({"a": [], "b": 1})));
            for value in values.into_iter().chain(with_sibling) {
                let accepted = levels <= MAX_CANONICAL_NESTING;
                let expected = (!accepted).then_some(ValidationError::InvalidRawQuery);
                assert_eq!(readable(&value), accepted, "{levels}");
                assert_eq!(
                    CanonicalQuery::from_telemetry_serializable(&value).err(),
                    expected,
                    "{levels}"
                );
            }
        }
    }

    #[test]
    fn a_redacted_literal_payload_does_not_count_toward_nesting() {
        let literal = serde_json::json!({"object": nested(200, Value::from(1))});
        let query = nested(MAX_CANONICAL_NESTING - 1, literal);
        let redacted = CanonicalQuery::from_telemetry_serializable(&query).expect("within limit");
        assert!(serde_json::from_str::<Value>(&redacted.to_string()).is_ok());
        let query = nested(1, query);
        assert_eq!(
            CanonicalQuery::from_telemetry_serializable(&query),
            Err(ValidationError::InvalidRawQuery)
        );
    }
}
