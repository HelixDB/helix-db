#![recursion_limit = "256"]

//! # helix-db Rust SDK
//!
//! The `helix-db` crate (imported as `helix_db`) is the Rust SDK for
//! [HelixDB](https://github.com/helixdb/helix-db). It pairs a query-builder DSL
//! with a small async HTTP client ([`Client`]) for running those queries
//! against a Helix instance.
//!
//! ## Crate layout
//!
//! - [`dsl`] — the query-builder DSL: traversals, predicates, batches, and the
//!   [`QueryRequest`] payload type. This is the bulk of the public API.
//! - The crate root ([`Client`], [`QueryBuilder`], [`QueryExecutionRequest`],
//!   [`HelixError`]) — the async execution surface that sends DSL queries over
//!   HTTP.
//!
//! ## The DSL
//!
//! The DSL is centered on two entry points — [`read_batch`] for read-only
//! transactions and [`write_batch`] for write-capable ones. You attach one or
//! more named traversals (each usually starting with [`g`]) via `.var_as(...)`,
//! then choose the result payload with `.returning(...)`:
//!
//! ```
//! use helix_db::dsl::prelude::*;
//!
//! let query = read_batch()
//!     .var_as(
//!         "user",
//!         g().n_where(SourcePredicate::eq("username", "alice")),
//!     )
//!     .var_as(
//!         "friends",
//!         g().n(NodeRef::var("user")).out(Some("FOLLOWS")).dedup().limit(100),
//!     )
//!     .returning(["user", "friends"]);
//! # let _ = query;
//! ```
//!
//! Most application code only needs this curated builder API, so bring the
//! prelude into scope:
//!
//! ```
//! use helix_db::dsl::prelude::*;
//! ```
//!
//! ## Grep
//!
//! `grep` keeps the rows of a scoped stream whose String property matches a
//! literal or regex [`GrepPattern`], in input order, so BM25, vector and graph
//! scopes compose with it. Kept rows carry `$match_count` and `$matches`
//! (`{start, end, text}`, in code points). Bind the hit after `grep` and read
//! them with `project_bindings`:
//!
//! ```
//! use helix_db::dsl::prelude::*;
//!
//! let evidence = read_batch()
//!     .var_as(
//!         "evidence",
//!         g().n(NodeRef::ids([101, 102]))
//!             .out(Some("HAS_PARAGRAPH"))
//!             .grep("Paragraph", "text", GrepPattern::regex_param("pattern"))
//!             .limit(20)
//!             .bind("hit")
//!             .project_bindings(vec![
//!                 BindingProjection::binding("hit", "$id", "paragraph"),
//!                 BindingProjection::binding("hit", "$match_count", "match_count"),
//!                 BindingProjection::binding("hit", "$matches", "matches"),
//!             ]),
//!     )
//!     .returning(["evidence"]);
//! let request = QueryRequest::read(evidence)
//!     .with_parameter_value("pattern", QueryValue::String(r"NCT\d{8}".to_string()));
//! let json = request.to_json_string()?;
//! assert!(json.contains(r#""grep_nodes_within":{"input":{"out""#));
//! assert!(json.contains(r#""pattern":{"regex":{"text":{"expr":{"param":"pattern"}}"#));
//! # Ok::<(), helix_db::QueryError>(())
//! ```
//!
//! ## Hybrid search
//!
//! `hybrid_search_nodes` / `hybrid_search_edges` fuse one vector search and
//! one BM25 search over a label with reciprocal rank fusion: each ID scores
//! `Σ 1 / (rrf_k + rank)` over the arms that found it (1-based ranks,
//! [`RrfK::DEFAULT`] is 60). Rows come back ordered by `$rrf_score`
//! descending, then `$id` ascending, and carry `$distance` / `$score` from the
//! arms that found them. Each arm's `k` (1 to 800) is its own result count;
//! `limit` (at most the two `k`s summed) cuts only the fused list. Use
//! `.hybrid_search(...)` on a node or edge stream to rank only its IDs:
//!
//! ```
//! use helix_db::dsl::prelude::*;
//!
//! let docs = read_batch()
//!     .var_as(
//!         "docs",
//!         g().hybrid_search_nodes(
//!             "Doc",
//!             HybridVectorArm::with("embedding", PropertyInput::param("vector"), 50usize),
//!             HybridTextArm::with("body", PropertyInput::param("query"), 50usize),
//!             10usize,
//!             RrfK::DEFAULT,
//!             None,
//!         )
//!         .project(vec![
//!             Projection::property("title", "title"),
//!             Projection::property("$rrf_score", "rrf_score"),
//!         ]),
//!     )
//!     .returning(["docs"]);
//! let json = QueryRequest::read(docs)
//!     .with_parameter_value("query", QueryValue::String("graph databases".to_string()))
//!     .to_json_string()?;
//! assert!(json.contains(r#""hybrid_search_nodes":{"label":"Doc""#));
//! assert!(json.contains(r#""rrf_k":60,"limit":{"literal":10}"#));
//! # Ok::<(), helix_db::QueryError>(())
//! ```
//!
//! ## Query helpers
//!
//! Annotate a builder with [`query`] to get a callable function that returns
//! [`Result<QueryRequest, QueryError>`]. Parameter coercion failures surface as
//! [`QueryError`] instead of panicking:
//!
//! ```
//! #![recursion_limit = "256"]
//! use helix_db::dsl::prelude::*;
//!
//! #[query]
//! fn find_user(name: String) -> ReadBatch {
//!     read_batch()
//!         .var_as(
//!             "user",
//!             g().n_where(SourcePredicate::eq("username", name)),
//!         )
//!         .returning(["user"])
//! }
//!
//! let request = find_user("alice".to_string())?;
//! assert_eq!(request.query_name(), Some("find_user"));
//! # Ok::<(), helix_db::QueryError>(())
//! ```
//!
//! ## Running queries
//!
//! Build a [`Client`], then send a [`QueryRequest`] to `/v2/query`:
//!
//! ```no_run
//! #![recursion_limit = "256"]
//! use helix_db::Client;
//! use helix_db::dsl::prelude::*;
//! use serde::Deserialize;
//!
//! #[derive(Deserialize)]
//! struct Friends { friends: Vec<u64> }
//!
//! #[query]
//! fn friends_of(name: String) -> ReadBatch {
//!     read_batch()
//!         .var_as(
//!             "friends",
//!             g().n_where(SourcePredicate::eq("username", name))
//!                 .out(Some("FOLLOWS")),
//!         )
//!         .returning(["friends"])
//! }
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let client = Client::new(Some("https://cluster.helix-db.com"))?
//!     .with_api_key(Some("hx_your_api_key"));
//!
//! let response: Friends = client.query(friends_of("alice".to_string())?).send().await?;
//! # let _ = response.friends;
//! # Ok(())
//! # }
//! ```
//!
//! See [`Client`] for the full request-building surface and error handling.
//! Compile-tested README mirrors live under `examples/`:
//! `basic_query`, `readme_sdk_query`, and `readme_macros_query`.

pub mod dsl;
pub mod graph;
pub mod lifecycle;

pub use helix_ast::error_code::{QueryErrorCode, UnknownQueryErrorCode};
pub use lifecycle::*;

#[cfg(feature = "embedded")]
use std::sync::Arc;
use std::{fmt, marker::PhantomData};

// Re-export the DSL surface (types, builders, `prelude`, etc.) at the crate
// root. This is also what makes the `crate::*` paths used inside `dsl.rs`
// resolve.
pub use dsl::*;

// Convenience re-export so `helix_db::prelude::*` is reachable directly, in
// addition to the canonical `helix_db::dsl::prelude::*`.
pub use dsl::prelude;

#[cfg(feature = "embedded")]
pub use db::config::{
    CacheConfig, CacheMode, ConfigError, DbConfig, DiskCacheConfig, FtsHybridCacheConfig,
    FtsMemoryCacheConfig, FtsWarmConfig, ObjectStoreWarmLevel, SimHasherCacheSettings,
    SlateHybridCacheConfig, SlateMemoryCacheConfig, SlateObjectStoreCacheSettings, SlateWarmConfig,
    VectorMemoryBudget, VectorMemoryHydrationMode, VectorMemorySettings, VectorPartWarm,
};
#[cfg(feature = "embedded")]
pub use db::{HelixDB, HelixDbMode, HelixDbSource};

use reqwest::{Client as ReqwestClient, StatusCode};
use serde::Deserialize;
use thiserror::Error;

/// Async HTTP client for running queries against a Helix instance.
///
/// A thin async wrapper over [`reqwest`] that knows how to reach a Helix
/// gateway's query routes. Construct it with [`Client::new`], optionally attach
/// a bearer API key via [`Client::with_api_key`], then build and send requests
/// through [`Client::query`].
///
/// The client is cheap to [`Clone`] — the underlying `reqwest::Client` shares
/// its connection pool — so a single instance can be reused across tasks.
///
/// Reachable as `helix_db::Client`.
///
/// # Examples
///
/// ```no_run
/// use helix_db::Client;
///
/// # fn run() -> Result<(), helix_db::HelixError> {
/// // Defaults to http://localhost:6969 when the URL is `None`.
/// let local = Client::new(None)?;
///
/// // Or point at a remote cluster and attach an API key.
/// let remote = Client::new(Some("https://cluster.helix-db.com"))?
///     .with_api_key(Some("hx_your_api_key"));
/// # let _ = (local, remote);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Client {
    backend: ClientBackend,
}

#[derive(Clone)]
enum ClientBackend {
    Server(ServerClient),
    #[cfg(feature = "embedded")]
    Embedded(Arc<db::HelixDB>),
}

#[derive(Debug, Clone)]
struct ServerClient {
    client: ReqwestClient,
    url: reqwest::Url,
    api_key: Option<String>,
    database_id: Option<String>,
}

impl ServerClient {
    /// Start a `POST` carrying the request options, the bearer key and the
    /// database ID that every query route expects.
    fn post(
        &self,
        url: reqwest::Url,
        headers: &[Option<(&str, &str)>; 4],
    ) -> reqwest::RequestBuilder {
        let mut request = self.client.post(url);
        for (key, value) in headers.iter().flatten() {
            request = request.header(*key, *value);
        }
        if let Some(api_key) = &self.api_key {
            request = request.bearer_auth(api_key);
        }
        if let Some(database_id) = &self.database_id {
            request = request.header("x-helix-database-id", database_id);
        }
        request
    }
}

impl fmt::Debug for Client {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.backend {
            ClientBackend::Server(server) => formatter
                .debug_struct("Client")
                .field("mode", &"server")
                .field("url", &server.url)
                .field("api_key", &server.api_key.as_ref().map(|_| "<redacted>"))
                .field("database_id", &server.database_id)
                .finish(),
            #[cfg(feature = "embedded")]
            ClientBackend::Embedded(_) => formatter
                .debug_struct("Client")
                .field("mode", &"embedded")
                .finish(),
        }
    }
}

/// Backwards-compatible alias for [`Client`].
pub type HelixDBClient = Client;

/// Lossless Cypher or SQL result. Graph IDs and integers outside the JSON safe
/// range use tagged values; applications may retain these envelopes unchanged.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct CypherResponse {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
}

/// The parameters of a SQL statement, in the lossless JSON of Cypher parameters.
///
/// `Positional` values bind each `?` in order (`$1`, `$2`, …); `Named` values
/// bind `:name`, `$name`, `@name` and `?N` placeholders by name.
///
/// ```
/// use helix_db::SqlParameters;
/// let positional = SqlParameters::from(vec![serde_json::json!(30)]);
/// assert_eq!(serde_json::to_value(&positional).unwrap(), serde_json::json!([30]));
/// let named = SqlParameters::from(std::collections::BTreeMap::from([(
///     "age".to_string(),
///     serde_json::json!(30),
/// )]));
/// assert_eq!(serde_json::to_value(&named).unwrap(), serde_json::json!({"age": 30}));
/// ```
#[derive(Debug, Clone, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(untagged)]
pub enum SqlParameters {
    Positional(Vec<serde_json::Value>),
    Named(std::collections::BTreeMap<String, serde_json::Value>),
}

impl Default for SqlParameters {
    fn default() -> Self {
        Self::Positional(Vec::new())
    }
}

impl From<Vec<serde_json::Value>> for SqlParameters {
    fn from(values: Vec<serde_json::Value>) -> Self {
        Self::Positional(values)
    }
}

impl From<std::collections::BTreeMap<String, serde_json::Value>> for SqlParameters {
    fn from(values: std::collections::BTreeMap<String, serde_json::Value>) -> Self {
        Self::Named(values)
    }
}

/// How SQL names map onto the graph for one request: a table to a node label
/// (or a join's middle table to a relationship type), and a join's `ON` column,
/// written `table.column`, to a relationship type. Names without a mapping are
/// used as written.
///
/// ```
/// let mappings = helix_db::SqlMappings::default()
///     .table("people", "Person")
///     .join_column("people.movie_id", "DIRECTED");
/// assert_eq!(
///     serde_json::to_value(&mappings).unwrap(),
///     serde_json::json!({"tables": {"people": "Person"}, "join_columns": {"people.movie_id": "DIRECTED"}}),
/// );
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SqlMappings {
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub tables: std::collections::BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub join_columns: std::collections::BTreeMap<String, String>,
}

impl SqlMappings {
    /// Map a table to a node label or relationship type.
    #[must_use]
    pub fn table(mut self, table: impl Into<String>, label: impl Into<String>) -> Self {
        self.tables.insert(table.into(), label.into());
        self
    }

    /// Map a join column, written `table.column`, to a relationship type.
    #[must_use]
    pub fn join_column(mut self, column: impl Into<String>, kind: impl Into<String>) -> Self {
        self.join_columns.insert(column.into(), kind.into());
        self
    }
}

impl Client {
    /// Execute one Cypher statement against a server or embedded handle.
    ///
    /// A modifying statement commits atomically. To set request options, use
    /// [`Client::request_builder`] and [`QueryBuilder::cypher`].
    pub async fn cypher(
        &self,
        query: &str,
        parameters: std::collections::BTreeMap<String, serde_json::Value>,
        query_name: Option<&str>,
    ) -> Result<CypherResponse, HelixError> {
        self.request_builder::<()>()
            .cypher(query, parameters, query_name)
            .send()
            .await
    }

    /// Plan one Cypher statement without executing it, returning the
    /// `POST /v2/cypher/explain` JSON. Planning a modifying statement writes nothing.
    /// Planning checks parameters, so supply every parameter the statement uses.
    ///
    /// ```no_run
    /// # async fn example(client: helix_db::Client) -> Result<(), helix_db::HelixError> {
    /// let params = std::collections::BTreeMap::from([("name".to_string(), serde_json::json!("Ada"))]);
    /// let plan = client
    ///     .explain_cypher("CREATE (:User {name: $name})", params, None)
    ///     .await?;
    /// assert_eq!(plan["effect"], "Write");
    /// # Ok(())
    /// # }
    /// ```
    pub async fn explain_cypher(
        &self,
        query: &str,
        parameters: std::collections::BTreeMap<String, serde_json::Value>,
        query_name: Option<&str>,
    ) -> Result<serde_json::Value, HelixError> {
        self.request_builder::<()>()
            .cypher(query, parameters, query_name)
            .explain()
            .await
    }

    /// Translate one SQL statement to Cypher and execute it like
    /// [`Client::cypher`] (`POST /v2/sql`).
    ///
    /// ```no_run
    /// # async fn example(client: helix_db::Client) -> Result<(), helix_db::HelixError> {
    /// let mappings = helix_db::SqlMappings::default().table("people", "Person");
    /// let response = client
    ///     .sql("SELECT p.name AS name FROM people p WHERE p.age > ?", vec![serde_json::json!(30)], &mappings, None)
    ///     .await?;
    /// assert_eq!(response.columns, ["name"]);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn sql(
        &self,
        query: &str,
        parameters: impl Into<SqlParameters>,
        mappings: &SqlMappings,
        query_name: Option<&str>,
    ) -> Result<CypherResponse, HelixError> {
        self.request_builder::<()>()
            .sql(query, parameters, mappings, query_name)
            .send()
            .await
    }

    /// Plan one SQL statement's translation without executing it, like
    /// [`Client::explain_cypher`] (`POST /v2/sql/explain`).
    pub async fn explain_sql(
        &self,
        query: &str,
        parameters: impl Into<SqlParameters>,
        mappings: &SqlMappings,
        query_name: Option<&str>,
    ) -> Result<serde_json::Value, HelixError> {
        self.request_builder::<()>()
            .sql(query, parameters, mappings, query_name)
            .explain()
            .await
    }
}

/// The statement language of a [`StatementRequest`], which selects its routes
/// and embedded methods.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Language {
    Cypher,
    Sql,
}

/// A Cypher or SQL statement ready to [`send`](Self::send) or
/// [`explain`](Self::explain), produced by [`QueryBuilder::cypher`] or
/// [`QueryBuilder::sql`]. Request options toggled on the builder apply to
/// either route.
pub struct StatementRequest<'hlx, 'a> {
    client: &'hlx HelixDBClient,
    headers: [Option<(&'a str, &'a str)>; 4],
    language: Language,
    body: serde_json::Value,
}

impl StatementRequest<'_, '_> {
    /// Execute the statement (`POST /v2/cypher` or `POST /v2/sql`). A modifying
    /// statement commits atomically; the request is sent once and never
    /// retried. A warm-only read that Helix Cloud answers with
    /// `204 No Content` returns no columns or rows.
    pub async fn send(self) -> Result<CypherResponse, HelixError> {
        let mut bytes = match &self.client.backend {
            ClientBackend::Server(server) => {
                let path = match self.language {
                    Language::Cypher => "/v2/cypher",
                    Language::Sql => "/v2/sql",
                };
                let Some(bytes) = self.post(server, path).await? else {
                    return Ok(CypherResponse {
                        columns: Vec::new(),
                        rows: Vec::new(),
                    });
                };
                bytes
            }
            #[cfg(feature = "embedded")]
            ClientBackend::Embedded(database) => {
                self.reject_embedded_options()?;
                let body = self.body.clone();
                let response = match self.language {
                    Language::Cypher => database.cypher(serde_json::from_value(body)?).await,
                    Language::Sql => database.sql(serde_json::from_value(body)?).await,
                }
                .map_err(embedded_cypher_error)?;
                serde_json::to_vec(&response)?
            }
        };
        Ok(simd_json::from_slice(&mut bytes)?)
    }

    /// Plan the statement without executing it (`POST /v2/cypher/explain` or
    /// `POST /v2/sql/explain`). A warm-only request that Helix Cloud answers
    /// with `204 No Content` returns [`serde_json::Value::Null`].
    pub async fn explain(self) -> Result<serde_json::Value, HelixError> {
        let mut bytes = match &self.client.backend {
            ClientBackend::Server(server) => {
                let path = match self.language {
                    Language::Cypher => "/v2/cypher/explain",
                    Language::Sql => "/v2/sql/explain",
                };
                let Some(bytes) = self.post(server, path).await? else {
                    return Ok(serde_json::Value::Null);
                };
                bytes
            }
            #[cfg(feature = "embedded")]
            ClientBackend::Embedded(database) => {
                self.reject_embedded_options()?;
                let body = self.body.clone();
                let explanation = match self.language {
                    Language::Cypher => {
                        database.explain_cypher(serde_json::from_value(body)?).await
                    }
                    Language::Sql => database.explain_sql(serde_json::from_value(body)?).await,
                }
                .map_err(embedded_cypher_error)?;
                serde_json::to_vec(&explanation)?
            }
        };
        Ok(simd_json::from_slice(&mut bytes)?)
    }

    /// The successful response body, or `None` for a warm `204 No Content`.
    async fn post(&self, server: &ServerClient, path: &str) -> Result<Option<Vec<u8>>, HelixError> {
        let url = server
            .url
            .join(path)
            .map_err(|e| HelixError::InvalidURL(e.to_string()))?;
        let response = server
            .post(url, &self.headers)
            .body(serde_json::to_vec(&self.body)?)
            .send()
            .await?;
        match response.status() {
            StatusCode::OK => Ok(Some(response.bytes().await?.to_vec())),
            StatusCode::NO_CONTENT => Ok(None),
            code => Err(remote_error(
                code,
                response.text().await.unwrap_or_default(),
            )),
        }
    }

    #[cfg(feature = "embedded")]
    fn reject_embedded_options(&self) -> Result<(), HelixError> {
        if self.headers.iter().skip(1).any(Option::is_some) {
            return Err(HelixError::InvalidRequest {
                details: "request options require server mode".to_string(),
            });
        }
        Ok(())
    }
}

#[cfg(feature = "embedded")]
fn embedded_cypher_error(error: db::cypher::Error) -> HelixError {
    HelixError::EmbeddedError {
        code: match &error {
            db::cypher::Error::Query(e) => e.code(),
            db::cypher::Error::Storage(e) => e.error_code().to_string(),
            db::cypher::Error::Json(_) => "response_serialization_error".into(),
        },
        details: error.to_string(),
    }
}

/// Metadata returned when the server responds with a status other than `200`
/// or the Cloud warm-success status `204`.
#[derive(Debug)]
pub struct RemoteError {
    status_code: u16,
    code: Option<String>,
    message: String,
    retryable: Option<bool>,
    details: Option<serde_json::Value>,
    raw_body: String,
}

impl RemoteError {
    /// Return the numeric HTTP status code.
    pub fn status_code(&self) -> u16 {
        self.status_code
    }

    /// Return the stable server error code, when present.
    pub fn code(&self) -> Option<&str> {
        self.code.as_deref()
    }

    /// Return the server-provided message or fallback message.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Return the server's explicit retry classification, when present.
    pub fn retryable(&self) -> Option<bool> {
        self.retryable
    }

    /// Return true only when the server explicitly marked the result retryable.
    pub fn is_retryable(&self) -> bool {
        self.retryable == Some(true)
    }

    /// Return structured server details, when present.
    pub fn details(&self) -> Option<&serde_json::Value> {
        self.details.as_ref()
    }

    /// Return the decoded response body before applying message fallbacks.
    pub fn raw_body(&self) -> &str {
        &self.raw_body
    }

    /// Return whether a transaction conflict aborted the request, so resending
    /// it unchanged may succeed.
    ///
    /// This reads the `transaction_conflict` code, not the status: HTTP 409
    /// also reports conflicts with the database's state, such as
    /// `unique_constraint_violation`, which fail again when resent.
    pub fn is_conflict(&self) -> bool {
        self.code() == Some(QueryErrorCode::TransactionConflict.as_str())
    }

    /// Return whether the status is HTTP 429 Too Many Requests.
    pub fn is_rate_limited(&self) -> bool {
        self.status_code == StatusCode::TOO_MANY_REQUESTS.as_u16()
    }
}

impl fmt::Display for RemoteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

/// Errors returned while building or executing a query request.
#[derive(Debug, Error)]
pub enum HelixError {
    /// Transport-level failure talking to the server (connection refused,
    /// timeout, TLS error, …), surfaced from [`reqwest`].
    #[error("Error communicating with server: {0}")]
    ReqwestError(#[from] reqwest::Error),
    /// The server responded with a status other than `200` or `204`.
    #[error("Got Error from server: {0}")]
    RemoteError(Box<RemoteError>),
    /// Failed to (de)serialize a request body or response payload.
    #[error("Error serializing data: {0}")]
    SerializationError(#[from] simd_json::Error),
    /// The base URL passed to [`Client::new`] could not be parsed, or the
    /// resolved query route was not a valid URL.
    #[error("Invalid URL: {0}")]
    InvalidURL(String),
    /// The request uses options that are unavailable for the selected client mode.
    #[error("Invalid request: {details}")]
    InvalidRequest {
        /// Description of the unsupported request shape.
        details: String,
    },
    /// Embedded DB execution failed.
    #[cfg(feature = "embedded")]
    #[error("Embedded DB error: {details}")]
    EmbeddedError {
        /// Static embedded error code.
        code: String,
        /// Error text from the embedded DB layer.
        details: String,
    },
}

/// Requests are written with serde_json, which keeps each `f32` in its
/// shortest form; responses are read with simd-json. Both failures are
/// serialization errors.
impl From<serde_json::Error> for HelixError {
    fn from(error: serde_json::Error) -> Self {
        Self::SerializationError(<simd_json::Error as serde::ser::Error>::custom(error))
    }
}

impl HelixError {
    /// Return the HTTP status code for a remote error.
    pub fn status_code(&self) -> Option<u16> {
        let Self::RemoteError(error) = self else {
            return None;
        };
        Some(error.status_code())
    }

    /// Return the stable server error code for a remote error.
    pub fn remote_code(&self) -> Option<&str> {
        let Self::RemoteError(error) = self else {
            return None;
        };
        error.code()
    }

    /// Return the server-provided message or fallback message.
    pub fn remote_message(&self) -> Option<&str> {
        let Self::RemoteError(error) = self else {
            return None;
        };
        Some(error.message())
    }

    /// Return the server's explicit retry classification for a remote error.
    pub fn retryable(&self) -> Option<bool> {
        let Self::RemoteError(error) = self else {
            return None;
        };
        error.retryable()
    }

    /// Return true when the failure is explicitly retryable.
    ///
    /// Remote failures are retryable only when the server says so. Embedded
    /// `index_backpressure` failures are retryable because the whole request
    /// was rejected without effect: a write before commit, or a strong search.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::RemoteError(error) => error.is_retryable(),
            #[cfg(feature = "embedded")]
            Self::EmbeddedError { .. } => self.is_index_backpressure(),
            Self::ReqwestError(_)
            | Self::SerializationError(_)
            | Self::InvalidURL(_)
            | Self::InvalidRequest { .. } => false,
        }
    }

    /// Return whether asynchronous vector/text index work rejected the request.
    ///
    /// Either a write was rejected before commit because the index backlog is
    /// full, or a strong search's answer lies behind more than 800 unpublished
    /// changes; eventual searches are never rejected this way. The whole
    /// request was rejected (HTTP 429, gRPC resource-exhausted); retry it
    /// unchanged after a backoff.
    pub fn is_index_backpressure(&self) -> bool {
        self.error_code() == Some(QueryErrorCode::IndexBackpressure.as_str())
    }

    /// Return structured server details for a remote error.
    pub fn remote_details(&self) -> Option<&serde_json::Value> {
        let Self::RemoteError(error) = self else {
            return None;
        };
        error.details()
    }

    /// Return the decoded response body before applying message fallbacks.
    pub fn raw_response_body(&self) -> Option<&str> {
        let Self::RemoteError(error) = self else {
            return None;
        };
        Some(error.raw_body())
    }

    /// Return whether a transaction conflict aborted the request
    /// ([`RemoteError::is_conflict`]).
    pub fn is_conflict(&self) -> bool {
        matches!(self, Self::RemoteError(error) if error.is_conflict())
    }

    /// Return whether the server reported an HTTP rate limit.
    pub fn is_rate_limited(&self) -> bool {
        matches!(self, Self::RemoteError(error) if error.is_rate_limited())
    }

    /// Return the stable query error code when the failure has one.
    #[must_use]
    pub fn error_code(&self) -> Option<&str> {
        match self {
            Self::RemoteError(error) => error.code(),
            Self::InvalidRequest { .. } => Some(QueryErrorCode::InvalidRequest.as_str()),
            #[cfg(feature = "embedded")]
            Self::EmbeddedError { code, .. } => Some(code),
            Self::ReqwestError(_) | Self::SerializationError(_) | Self::InvalidURL(_) => None,
        }
    }
}

fn remote_error(status: StatusCode, raw_body: String) -> HelixError {
    let structured = serde_json::from_str::<serde_json::Value>(&raw_body).ok();
    let object = structured.as_ref().and_then(serde_json::Value::as_object);
    let error_field = object
        .and_then(|body| body.get("error"))
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty());
    let msg_field = object
        .and_then(|body| body.get("msg"))
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty());
    let code_field = object
        .and_then(|body| body.get("code"))
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty());
    let message_field = object
        .and_then(|body| body.get("message"))
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty());
    let current_envelope = error_field.zip(msg_field);
    let legacy_envelope = error_field.zip(code_field);
    let code = current_envelope
        .map(|(code, _)| code)
        .or_else(|| legacy_envelope.map(|(_, code)| code))
        .or(code_field)
        .map(str::to_string);
    let message = current_envelope
        .map(|(_, message)| message)
        .or_else(|| legacy_envelope.map(|(message, _)| message))
        .or(message_field)
        .or(error_field)
        .map(str::to_string)
        .unwrap_or_else(|| {
            if raw_body.is_empty() {
                status.canonical_reason().map_or_else(
                    || format!("unknown error with code: {status}"),
                    str::to_string,
                )
            } else {
                raw_body.clone()
            }
        });
    let details = object.and_then(|body| body.get("details")).cloned();
    let retryable = object
        .and_then(|body| body.get("retryable"))
        .and_then(serde_json::Value::as_bool);

    HelixError::RemoteError(Box::new(RemoteError {
        status_code: status.as_u16(),
        code,
        message,
        retryable,
        details,
        raw_body,
    }))
}

impl Client {
    /// Create a client pointed at a Helix instance.
    ///
    /// `url` is the instance base URL; when `None`, it defaults to
    /// `http://localhost:6969`. The `/v2/query` base route is resolved up front
    /// and reused by every request.
    ///
    /// # Errors
    ///
    /// Returns [`HelixError::InvalidURL`] if `url` (or the resolved query route)
    /// cannot be parsed.
    pub fn new(url: Option<&str>) -> Result<Self, HelixError> {
        Self::server(url)
    }

    /// Create a server-mode client pointed at a Helix instance.
    pub fn server(url: Option<&str>) -> Result<Self, HelixError> {
        // Resolve the query endpoint up front. `send()` reuses it for every request.
        let url = reqwest::Url::parse(url.unwrap_or("http://localhost:6969"))
            .map_err(|e| HelixError::InvalidURL(e.to_string()))?
            .join("/v2/query")
            .map_err(|e| HelixError::InvalidURL(e.to_string()))?;
        Ok(Self {
            backend: ClientBackend::Server(ServerClient {
                client: ReqwestClient::new(),
                url,
                api_key: None,
                database_id: None,
            }),
        })
    }

    /// Create an embedded-mode writer client backed by the DB crate.
    #[cfg(feature = "embedded")]
    pub async fn open(source: HelixDbSource) -> Result<Self, HelixError> {
        db::HelixDB::open(source)
            .await
            .map(|db| Self {
                backend: ClientBackend::Embedded(Arc::new(db)),
            })
            .map_err(embedded_error)
    }

    /// Create an embedded-mode writer client with explicit DB config.
    ///
    /// [`CacheMode::VectorMemoryOnly`] disables SlateDB and object-store
    /// caches; canonical data still uses the selected [`HelixDbSource`].
    ///
    /// [`HelixDbSource::embedded_default_config`] keeps SlateDB's in-memory
    /// block and metadata caches small. Write-heavy loads whose working set
    /// outgrows them should raise both:
    ///
    /// ```
    /// use helix_db::{CacheMode, Client, HelixDbSource, SlateMemoryCacheConfig};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let source = HelixDbSource::InMemory {
    ///     database: "bulk-load".to_string(),
    /// };
    /// let config = source.embedded_default_config();
    /// let CacheMode::Memory { slate_warm, fts, .. } = config.cache().mode().clone() else {
    ///     unreachable!("embedded in-memory and disk sources use CacheMode::Memory");
    /// };
    /// let cache = config.cache().clone().with_mode(CacheMode::Memory {
    ///     slate_db: SlateMemoryCacheConfig::try_new(1 << 30, 256 << 20)?, // block, metadata
    ///     slate_warm,
    ///     fts,
    /// });
    /// let client = Client::open_with_config(source, config.with_cache(cache)).await?;
    /// # drop(client);
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "embedded")]
    pub async fn open_with_config(
        source: HelixDbSource,
        config: DbConfig,
    ) -> Result<Self, HelixError> {
        db::HelixDB::open_with_config(source, config)
            .await
            .map(|db| Self {
                backend: ClientBackend::Embedded(Arc::new(db)),
            })
            .map_err(embedded_error)
    }

    /// Create an embedded-mode read-only client backed by the DB crate.
    #[cfg(feature = "embedded")]
    pub async fn open_reader(source: HelixDbSource) -> Result<Self, HelixError> {
        db::HelixDB::open_reader(source)
            .await
            .map(|db| Self {
                backend: ClientBackend::Embedded(Arc::new(db)),
            })
            .map_err(embedded_error)
    }

    /// Create an embedded-mode read-only client with explicit DB config.
    #[cfg(feature = "embedded")]
    pub async fn open_reader_with_config(
        source: HelixDbSource,
        config: DbConfig,
    ) -> Result<Self, HelixError> {
        db::HelixDB::open_reader_with_config(source, config)
            .await
            .map(|db| Self {
                backend: ClientBackend::Embedded(Arc::new(db)),
            })
            .map_err(embedded_error)
    }

    /// Attach (or clear) the bearer API key sent with every request.
    ///
    /// Passing `Some(key)` sets an `Authorization: Bearer <key>` header on each
    /// request; passing `None` clears any previously set key.
    pub fn with_api_key(mut self, api_key: Option<&str>) -> Self {
        match &mut self.backend {
            ClientBackend::Server(server) => {
                server.api_key = api_key.map(|key| key.to_string());
            }
            #[cfg(feature = "embedded")]
            ClientBackend::Embedded(_) => {}
        }
        self
    }

    /// Attach (or clear) the database ID sent with every request.
    ///
    /// Passing `Some(id)` sets the `x-helix-database-id` header, which Helix
    /// Cloud requires to select a database; passing `None` clears it.
    pub fn with_database_id(mut self, database_id: Option<&str>) -> Self {
        match &mut self.backend {
            ClientBackend::Server(server) => {
                server.database_id = database_id.map(|id| id.to_string());
            }
            #[cfg(feature = "embedded")]
            ClientBackend::Embedded(_) => {}
        }
        self
    }

    /// Execute an SDK-built query request.
    ///
    /// In server mode this posts to `/v2/query`. In embedded mode this executes
    /// directly against the in-process [`HelixDB`].
    pub fn query<R: for<'de> Deserialize<'de>>(
        &self,
        request: QueryRequest,
    ) -> QueryExecutionRequest<'_, 'static, R> {
        QueryBuilder::new(self).query(request)
    }

    /// Plan an SDK-built query request without executing it, returning the
    /// `POST /v2/query/explain` JSON diagnostics.
    ///
    /// Planning a write batch writes nothing. To set request options, use
    /// [`Client::request_builder`], [`QueryBuilder::query`], and
    /// [`QueryExecutionRequest::explain`].
    pub async fn explain_query(
        &self,
        request: QueryRequest,
    ) -> Result<serde_json::Value, HelixError> {
        QueryBuilder::<serde_json::Value>::new(self)
            .query(request)
            .explain()
            .await
    }

    /// Execute a query while retaining the response as raw bytes.
    ///
    /// Graph loading uses this path so Rust validates and constructs the graph
    /// without an intermediate language-level object graph.
    pub fn query_raw(&self, request: QueryRequest) -> QueryExecutionRequest<'_, 'static, Vec<u8>> {
        QueryBuilder::new(self).query(request)
    }

    /// Start building an advanced server request.
    ///
    /// `R` is the type the JSON response body is deserialized into by
    /// [`QueryExecutionRequest::send`]. Returns a [`QueryBuilder`] on which you can toggle
    /// request headers, then attach a request with [`QueryBuilder::query`].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// #![recursion_limit = "256"]
    /// use helix_db::Client;
    /// use helix_db::dsl::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct Users { count: u64 }
    ///
    /// # async fn run(client: &Client, request: QueryRequest) -> Result<(), helix_db::HelixError> {
    /// let response: Users = client.query(request).send().await?;
    /// # let _ = response;
    /// # Ok(())
    /// # }
    /// ```
    pub fn request_builder<R: for<'de> Deserialize<'de>>(&self) -> QueryBuilder<'_, '_, R> {
        QueryBuilder::new(self)
    }

    /// Flush and close an embedded database handle.
    ///
    /// Server clients do not own database state, so closing them is a no-op.
    pub async fn close(&self) -> Result<(), HelixError> {
        match &self.backend {
            ClientBackend::Server(_) => Ok(()),
            #[cfg(feature = "embedded")]
            ClientBackend::Embedded(database) => database.close().await.map_err(embedded_error),
        }
    }
}

#[cfg(feature = "embedded")]
fn embedded_error(error: db::error::HelixDbError) -> HelixError {
    HelixError::EmbeddedError {
        code: error.error_code().to_string(),
        details: error.to_string(),
    }
}

/// Fluent builder for a single request, produced by [`Client::query`].
///
/// Optional server header toggles ([`writer_only`](Self::writer_only),
/// [`warm_only`](Self::warm_only),
/// [`should_await_durability`](Self::should_await_durability)) can be chained,
/// then [`query`](Self::query) transitions to a [`QueryExecutionRequest`] ready
/// to [`send`](QueryExecutionRequest::send).
///
/// `R` is the response deserialization target carried through to `send()`.
pub struct QueryBuilder<'hlx, 'a, R> {
    client: &'hlx HelixDBClient,
    headers: [Option<(&'a str, &'a str)>; 4],
    _phantom: PhantomData<R>,
}

impl<'hlx, 'a, R> QueryBuilder<'hlx, 'a, R> {
    /// Create a builder seeded with the `Content-Type: application/json` header.
    ///
    /// Prefer [`Client::query`], which calls this for you.
    #[must_use]
    pub fn new(client: &'hlx HelixDBClient) -> Self {
        let mut headers = [None; 4];
        headers[0] = Some(("Content-Type", "application/json"));
        Self {
            client,
            headers,
            _phantom: PhantomData,
        }
    }

    /// Require the request to be served by a writer node.
    ///
    /// Sets the `x-helix-require-writer` header.
    #[must_use]
    pub fn writer_only(mut self) -> Self {
        self.headers[1] = Some(("x-helix-require-writer", "true"));
        self
    }

    /// Only execute if the query is already warm (reads only).
    ///
    /// Sets the `x-helix-warm` header.
    #[must_use]
    pub fn warm_only(mut self) -> Self {
        self.headers[2] = Some(("x-helix-warm", "true"));
        self
    }

    /// Choose whether a write request blocks until the write is durable.
    ///
    /// Sets the `x-helix-await-durable` header to `"true"` or `"false"`.
    #[must_use]
    pub fn should_await_durability(mut self, should: bool) -> Self {
        self.headers[3] = Some((
            "x-helix-await-durable",
            if should { "true" } else { "false" },
        ));
        self
    }

    /// Target the query route at `/v2/query`.
    ///
    /// The [`QueryRequest`] (DSL query plus parameters) is serialized as
    /// the request body. Build one directly or with a `#[query]` helper, then
    /// call [`QueryExecutionRequest::send`].
    #[must_use]
    pub fn query(self, query: QueryRequest) -> QueryExecutionRequest<'hlx, 'a, R> {
        QueryExecutionRequest {
            client: self.client,
            headers: self.headers,
            query,
            _phantom: PhantomData,
        }
    }

    /// Target the Cypher routes with one statement and its lossless JSON
    /// parameters, then [`send`](StatementRequest::send) or
    /// [`explain`](StatementRequest::explain) it.
    #[must_use]
    pub fn cypher(
        self,
        query: &str,
        parameters: std::collections::BTreeMap<String, serde_json::Value>,
        query_name: Option<&str>,
    ) -> StatementRequest<'hlx, 'a> {
        StatementRequest {
            client: self.client,
            headers: self.headers,
            language: Language::Cypher,
            body: serde_json::json!({"query": query, "parameters": parameters, "query_name": query_name}),
        }
    }

    /// Target the SQL routes with one statement, its parameters and name
    /// mappings, then [`send`](StatementRequest::send) or
    /// [`explain`](StatementRequest::explain) it.
    #[must_use]
    pub fn sql(
        self,
        query: &str,
        parameters: impl Into<SqlParameters>,
        mappings: &SqlMappings,
        query_name: Option<&str>,
    ) -> StatementRequest<'hlx, 'a> {
        StatementRequest {
            client: self.client,
            headers: self.headers,
            language: Language::Sql,
            body: serde_json::json!({
                "query": query,
                "parameters": parameters.into(),
                "query_name": query_name,
                "mappings": mappings,
            }),
        }
    }
}

/// A fully addressed request, ready to [`send`](Self::send).
///
/// Produced once a query has been attached via [`QueryBuilder::query`].
pub struct QueryExecutionRequest<'hlx, 'a, R> {
    client: &'hlx HelixDBClient,
    headers: [Option<(&'a str, &'a str)>; 4],
    query: QueryRequest,
    _phantom: PhantomData<R>,
}

struct QueryResponse {
    status: StatusCode,
    body: Vec<u8>,
}

impl<'hlx, 'a, R> QueryExecutionRequest<'hlx, 'a, R> {
    async fn execute(self) -> Result<QueryResponse, HelixError> {
        match &self.client.backend {
            ClientBackend::Server(server) => {
                let response = server
                    .post(server.url.clone(), &self.headers)
                    .body(serde_json::to_vec(&self.query)?)
                    .send()
                    .await?;
                match response.status() {
                    status @ (StatusCode::OK | StatusCode::NO_CONTENT) => {
                        let body = response.bytes().await?.to_vec();
                        Ok(QueryResponse { status, body })
                    }
                    code => Err(remote_error(
                        code,
                        response.text().await.unwrap_or_default(),
                    )),
                }
            }
            #[cfg(feature = "embedded")]
            ClientBackend::Embedded(db) => {
                if self.headers.iter().skip(1).any(Option::is_some) {
                    return Err(HelixError::InvalidRequest {
                        details: "request options require server mode".to_string(),
                    });
                }
                let request = serde_json::to_vec(&self.query)?;
                db.query_json(&request)
                    .await
                    .map(|body| QueryResponse {
                        status: StatusCode::OK,
                        body,
                    })
                    .map_err(embedded_error)
            }
        }
    }

    /// Send the request and return the successful response body unchanged.
    pub async fn send_bytes(self) -> Result<Vec<u8>, HelixError> {
        self.execute().await.map(|response| response.body)
    }

    /// Plan the query without executing it (`POST /v2/query/explain` in server
    /// mode, or `HelixDB::explain_query_json` in embedded mode).
    ///
    /// Returns `serde_json::Value::Null` when a warm-only read answers
    /// `204 No Content`.
    pub async fn explain(self) -> Result<serde_json::Value, HelixError> {
        let mut bytes = match &self.client.backend {
            ClientBackend::Server(server) => {
                let url = server
                    .url
                    .join("/v2/query/explain")
                    .map_err(|e| HelixError::InvalidURL(e.to_string()))?;
                let response = server
                    .post(url, &self.headers)
                    .body(serde_json::to_vec(&self.query)?)
                    .send()
                    .await?;
                match response.status() {
                    StatusCode::OK => response.bytes().await?.to_vec(),
                    StatusCode::NO_CONTENT => return Ok(serde_json::Value::Null),
                    code => {
                        return Err(remote_error(
                            code,
                            response.text().await.unwrap_or_default(),
                        ));
                    }
                }
            }
            #[cfg(feature = "embedded")]
            ClientBackend::Embedded(db) => {
                if self.headers.iter().skip(1).any(Option::is_some) {
                    return Err(HelixError::InvalidRequest {
                        details: "request options require server mode".to_string(),
                    });
                }
                let request = serde_json::to_vec(&self.query)?;
                db.explain_query_json(&request)
                    .await
                    .map_err(embedded_error)?
            }
        };
        Ok(simd_json::from_slice(&mut bytes)?)
    }
}

impl<'hlx, 'a, R: for<'de> Deserialize<'de>> QueryExecutionRequest<'hlx, 'a, R> {
    /// Send the request and deserialize the response body into `R`.
    ///
    /// Sends the request to `/v2/query`, applies the toggled headers and bearer
    /// API key, and awaits the response.
    ///
    /// # Errors
    ///
    /// - [`HelixError::ReqwestError`] for transport failures.
    /// - [`HelixError::RemoteError`] for any response other than `200` or the
    ///   Cloud warm-success status `204` (carrying the server's body or status
    ///   reason).
    /// - [`HelixError::SerializationError`] if the request payload cannot be
    ///   serialized or the response body cannot be deserialized into `R`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// #![recursion_limit = "256"]
    /// use helix_db::Client;
    /// use helix_db::dsl::prelude::*;
    /// use serde::Deserialize;
    ///
    /// #[derive(Deserialize)]
    /// struct AddUserResponse { user_id: u64 }
    ///
    /// # async fn run(client: &Client, request: QueryRequest) -> Result<(), helix_db::HelixError> {
    /// let response: AddUserResponse = client.query(request).send().await?;
    /// # let _ = response.user_id;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn send(self) -> Result<R, HelixError> {
        let mut response = self.execute().await?;
        if response.status == StatusCode::NO_CONTENT {
            simd_json::from_reader::<_, R>(&b"null"[..]).map_err(Into::into)
        } else {
            simd_json::from_slice::<R>(&mut response.body).map_err(Into::into)
        }
    }
}

extern crate self as helix_db;

#[cfg(test)]
mod tests {
    use helix_db::dsl::prelude::*;
    use std::collections::BTreeMap;

    #[query]
    fn query1(name: String) {
        // helix_db query that returns a read query or write query
        read_batch()
            .var_as("user", g().n_where(SourcePredicate::eq("username", name)))
            .var_as(
                "friends",
                g().n(NodeRef::var("user"))
                    .out(Some("FOLLOWS"))
                    .dedup()
                    .limit(100),
            )
            .returning(["user", "friends"])
    }

    #[test]
    fn query1_builds_query_request() {
        // Calling the registered fn with concrete args yields a validated QueryRequest.
        let query = query1(String::from("alice")).unwrap();

        assert!(matches!(query.request_type(), QueryRequestType::Read));
        assert_eq!(query.query_name(), Some("query1"));
        let params = query.parameters().expect("parameters present");
        assert!(matches!(
            params.get("name"),
            Some(QueryValue::String(s)) if s == "alice"
        ));
    }

    #[test]
    fn query_request_serializes_query_name() {
        let unnamed = QueryRequest::read(
            read_batch()
                .var_as("count", g().n_with_label("User").count())
                .returning(["count"]),
        )
        .to_json_string()
        .expect("serialize unnamed query request");
        assert!(
            unnamed.contains(r#""query_name":null"#),
            "unnamed request should serialize query_name=null: {unnamed}"
        );

        let named = QueryRequest::read(read_batch())
            .with_query_name("find_users")
            .to_json_string()
            .expect("serialize named query request");
        assert!(
            named.contains(r#""query_name":"find_users""#),
            "named request should serialize query_name: {named}"
        );
    }

    // ---- Group 1: every #[query] param type coerces correctly -----------

    #[query]
    fn q_bool(flag: bool) {
        read_batch()
            .var_as("v", g().n_where(SourcePredicate::eq("field", flag)))
            .returning(["v"])
    }
    #[query]
    fn q_i64(num: i64) {
        read_batch()
            .var_as("v", g().n_where(SourcePredicate::eq("field", num)))
            .returning(["v"])
    }
    #[query]
    fn q_f64(x: f64) {
        read_batch()
            .var_as("v", g().n_where(SourcePredicate::eq("field", x)))
            .returning(["v"])
    }
    #[query]
    fn q_f32(x: f32) {
        read_batch()
            .var_as("v", g().n_where(SourcePredicate::eq("field", x)))
            .returning(["v"])
    }
    #[query]
    fn q_datetime(ts: DateTime) {
        read_batch()
            .var_as("v", g().n_where(SourcePredicate::eq("field", ts)))
            .returning(["v"])
    }
    #[query]
    fn q_value(val: ParamValue) {
        read_batch()
            .var_as("v", g().n_where(SourcePredicate::eq("field", val)))
            .returning(["v"])
    }
    #[query]
    fn q_object(obj: ParamObject) {
        read_batch()
            .var_as("v", g().n_where(SourcePredicate::eq("field", obj)))
            .returning(["v"])
    }
    #[query]
    fn q_array(items: Vec<String>) {
        read_batch()
            .var_as("v", g().n_where(SourcePredicate::eq("field", items)))
            .returning(["v"])
    }
    #[query]
    fn q_map(map: BTreeMap<String, String>) {
        read_batch()
            .var_as("v", g().n_where(SourcePredicate::eq("field", map)))
            .returning(["v"])
    }
    #[query]
    #[allow(unused_variables)] // bytes coercion errors without reading the value (see test below)
    fn q_bytes(blob: Vec<u8>) {
        read_batch()
            .var_as("v", g().n_where(SourcePredicate::eq("field", blob)))
            .returning(["v"])
    }

    #[test]
    fn param_types_coerce_correctly() {
        // bool
        let r = q_bool(true).unwrap();
        assert!(matches!(r.request_type(), QueryRequestType::Read));
        assert!(matches!(
            r.parameters().unwrap().get("flag"),
            Some(QueryValue::Bool(true))
        ));
        assert!(matches!(
            r.parameter_types().unwrap().get("flag"),
            Some(QueryParamType::Bool)
        ));

        // i64
        let r = q_i64(7).unwrap();
        assert!(matches!(
            r.parameters().unwrap().get("num"),
            Some(QueryValue::I64(7))
        ));
        assert!(matches!(
            r.parameter_types().unwrap().get("num"),
            Some(QueryParamType::I64)
        ));

        // f64
        let r = q_f64(1.5).unwrap();
        assert!(matches!(
            r.parameters().unwrap().get("x"),
            Some(QueryValue::F64(v)) if *v == 1.5
        ));
        assert!(matches!(
            r.parameter_types().unwrap().get("x"),
            Some(QueryParamType::F64)
        ));

        // f32
        let r = q_f32(1.5f32).unwrap();
        assert!(matches!(
            r.parameters().unwrap().get("x"),
            Some(QueryValue::F32(v)) if *v == 1.5f32
        ));
        assert!(matches!(
            r.parameter_types().unwrap().get("x"),
            Some(QueryParamType::F32)
        ));

        // DateTime -> normalized datetime millis, sent as its RFC3339 string
        let r = q_datetime(DateTime::from_millis(0)).unwrap();
        assert!(matches!(
            r.parameters().unwrap().get("ts"),
            Some(QueryValue::DateTime(0))
        ));
        assert!(matches!(
            r.parameter_types().unwrap().get("ts"),
            Some(QueryParamType::DateTime)
        ));

        // ParamValue (PropertyValue)
        let r = q_value(PropertyValue::I64(5)).unwrap();
        assert!(matches!(
            r.parameters().unwrap().get("val"),
            Some(QueryValue::I64(5))
        ));
        assert!(matches!(
            r.parameter_types().unwrap().get("val"),
            Some(QueryParamType::Value)
        ));

        // ParamObject (BTreeMap<String, PropertyValue>)
        let mut obj = BTreeMap::new();
        obj.insert("k".to_string(), PropertyValue::String("x".to_string()));
        let r = q_object(obj).unwrap();
        assert!(matches!(
            r.parameters().unwrap().get("obj"),
            Some(QueryValue::Object(_))
        ));
        assert!(matches!(
            r.parameter_types().unwrap().get("obj"),
            Some(QueryParamType::Object)
        ));

        // Vec<String> -> Array(String)
        let r = q_array(vec!["a".to_string(), "b".to_string()]).unwrap();
        match r.parameters().unwrap().get("items") {
            Some(QueryValue::Array(items)) => {
                assert_eq!(items.len(), 2);
                assert!(matches!(&items[0], QueryValue::String(s) if s == "a"));
                assert!(matches!(&items[1], QueryValue::String(s) if s == "b"));
            }
            other => panic!("expected array, got {other:?}"),
        }
        assert!(matches!(
            r.parameter_types().unwrap().get("items"),
            Some(QueryParamType::Array(inner)) if matches!(**inner, QueryParamType::String)
        ));

        // BTreeMap<String, String> -> Object
        let mut map = BTreeMap::new();
        map.insert("k".to_string(), "v".to_string());
        let r = q_map(map).unwrap();
        assert!(matches!(
            r.parameters().unwrap().get("map"),
            Some(QueryValue::Object(_))
        ));
        assert!(matches!(
            r.parameter_types().unwrap().get("map"),
            Some(QueryParamType::Object)
        ));
    }

    #[query]
    fn q_rows(rows: Vec<ParamObject>) {
        // `for_each_param` names the parameter rather than reading its
        // binding, and `#[query]` does not carry attributes onto the body.
        let _ = rows;
        write_batch().for_each_param(
            "rows",
            write_batch().var_as(
                "event",
                g().add_n(
                    "Event",
                    vec![
                        ("name", PropertyInput::param("name")),
                        ("at", PropertyInput::param("at")),
                    ],
                ),
            ),
        )
    }
    #[query]
    fn q_datetime_map(times: BTreeMap<String, DateTime>) {
        read_batch()
            .var_as("v", g().n_where(SourcePredicate::eq("field", times)))
            .returning(["v"])
    }

    /// Typed fields for `#[query]` parameters follow the converted value, and
    /// survive the JSON a remote server parses.
    fn declared_and_reparsed(request: &QueryRequest, name: &str) -> QueryParamType {
        let reparsed =
            QueryRequest::from_json_slice(request.to_json_string().unwrap().as_bytes()).unwrap();
        assert_eq!(reparsed.parameters(), request.parameters());
        request.parameter_types().unwrap()[name].clone()
    }

    #[test]
    fn datetimes_inside_maps_values_and_rows_are_declared_date_time() {
        let fields = |fields: Vec<(&str, QueryParamType)>| {
            QueryParamType::Record(ObjectFields::new(fields).unwrap())
        };
        let row = |name: &str, at: Option<i64>| {
            ParamObject::from([
                ("name".to_string(), PropertyValue::from(name)),
                (
                    "at".to_string(),
                    at.map_or(PropertyValue::Null, PropertyValue::DateTime),
                ),
            ])
        };

        let rows = q_rows(vec![row("a", Some(0)), row("b", Some(1_000))]).unwrap();
        assert_eq!(
            declared_and_reparsed(&rows, "rows"),
            QueryParamType::Array(Box::new(fields(vec![
                ("at", QueryParamType::DateTime),
                ("name", QueryParamType::Value),
            ])))
        );
        assert!(matches!(
            &rows.parameters().unwrap()["rows"],
            QueryValue::Array(values) if matches!(
                &values[1],
                QueryValue::Object(fields) if fields["at"] == QueryValue::DateTime(1_000)
            )
        ));
        // Rows without datetimes keep the untyped declaration.
        let untyped = q_rows(vec![row("a", None), row("b", None)]).unwrap();
        assert_eq!(
            declared_and_reparsed(&untyped, "rows"),
            QueryParamType::Array(Box::new(QueryParamType::Object))
        );
        assert_eq!(
            declared_and_reparsed(&q_rows(Vec::new()).unwrap(), "rows"),
            QueryParamType::Array(Box::new(QueryParamType::Object))
        );
        // A datetime column that is null in some rows is declared nullable,
        // so the other rows still store datetimes.
        let nullable_row = fields(vec![
            (
                "at",
                QueryParamType::Nullable(Box::new(QueryParamType::DateTime)),
            ),
            ("name", QueryParamType::Value),
        ]);
        let nullable_at = QueryParamType::Array(Box::new(nullable_row.clone()));
        for rows in [
            vec![row("a", Some(0)), row("b", None)],
            vec![row("a", None), row("b", Some(0)), row("c", None)],
        ] {
            let request = q_rows(rows).unwrap();
            assert_eq!(declared_and_reparsed(&request, "rows"), nullable_at);
        }
        // An empty array fits any element type, in either order.
        let tagged = |tags: Vec<PropertyValue>| {
            let mut row = row("a", Some(0));
            row.insert("tags".to_string(), PropertyValue::array(tags));
            row
        };
        let tagged_type = QueryParamType::Array(Box::new(fields(vec![
            ("at", QueryParamType::DateTime),
            ("name", QueryParamType::Value),
            (
                "tags",
                QueryParamType::Array(Box::new(QueryParamType::DateTime)),
            ),
        ])));
        for rows in [
            vec![tagged(Vec::new()), tagged(vec![PropertyValue::DateTime(1)])],
            vec![tagged(vec![PropertyValue::DateTime(1)]), tagged(Vec::new())],
        ] {
            let request = q_rows(rows).unwrap();
            assert_eq!(declared_and_reparsed(&request, "rows"), tagged_type);
        }
        // Array fields that conflict name the array and the array type the
        // earlier rows need, in either order and through an object element.
        let tagged_object =
            |tag: PropertyValue| tagged(vec![PropertyValue::object(vec![("at", tag)])]);
        for (rows, expected, actual) in [
            (
                vec![
                    tagged(vec![PropertyValue::DateTime(1)]),
                    tagged(vec![PropertyValue::from("x")]),
                ],
                QueryParamType::Array(Box::new(QueryParamType::DateTime)),
                "an array whose elements do not fit it",
            ),
            (
                vec![
                    tagged(vec![PropertyValue::from("x")]),
                    tagged(vec![PropertyValue::DateTime(1)]),
                ],
                QueryParamType::Value,
                "an array holding datetimes where earlier elements hold none",
            ),
            (
                vec![
                    tagged_object(PropertyValue::DateTime(1)),
                    tagged_object(PropertyValue::from("x")),
                ],
                QueryParamType::Array(Box::new(fields(vec![("at", QueryParamType::DateTime)]))),
                "an array whose elements do not fit it",
            ),
        ] {
            let error = q_rows(rows).unwrap_err();
            assert!(
                matches!(
                    &error,
                    QueryError::ParameterTypeMismatch { path, expected: found, actual: got }
                        if path == "rows[1].tags" && *found == expected && *got == actual
                ),
                "{error:?}"
            );
        }
        // Rows needing declarations no one type holds fail instead of
        // sending a datetime as text, naming the field where they conflict.
        let mut text = row("b", None);
        text.insert("at".to_string(), PropertyValue::from("2026-07-28"));
        assert!(matches!(
            q_rows(vec![row("a", Some(0)), row("c", None), text.clone()]),
            Err(QueryError::ParameterTypeMismatch { path, expected, actual })
                if path == "rows[2].at"
                    && expected == QueryParamType::DateTime
                    && actual == "a value without datetimes"
        ));
        // In either order: text first, then a datetime under the same key.
        assert!(matches!(
            q_rows(vec![text, row("a", Some(0))]),
            Err(QueryError::ParameterTypeMismatch { path, expected, actual })
                if path == "rows[1].at"
                    && expected == QueryParamType::Value
                    && actual == "a datetime where earlier elements hold none"
        ));
        let mut listed = row("c", None);
        listed.insert(
            "at".to_string(),
            PropertyValue::array(vec![PropertyValue::DateTime(0)]),
        );
        assert!(matches!(
            q_rows(vec![row("a", Some(0)), listed]),
            Err(QueryError::ParameterTypeMismatch { path, expected, actual })
                if path == "rows[1].at" && expected == QueryParamType::DateTime && actual == "array"
        ));
        let mut extra = row("c", Some(0));
        extra.insert("seen".to_string(), PropertyValue::DateTime(0));
        let extra = q_rows(vec![row("a", Some(0)), extra]).unwrap();
        assert_eq!(
            declared_and_reparsed(&extra, "rows"),
            QueryParamType::Array(Box::new(fields(vec![
                ("at", QueryParamType::DateTime),
                ("name", QueryParamType::Value),
                (
                    "seen",
                    QueryParamType::Nullable(Box::new(QueryParamType::DateTime))
                ),
            ])))
        );

        let nested = q_value(PropertyValue::object(vec![
            ("at", PropertyValue::DateTime(0)),
            (
                "history",
                PropertyValue::array(vec![PropertyValue::DateTime(1), PropertyValue::DateTime(2)]),
            ),
            ("note", PropertyValue::from("x")),
        ]))
        .unwrap();
        assert_eq!(
            declared_and_reparsed(&nested, "val"),
            fields(vec![
                ("at", QueryParamType::DateTime),
                (
                    "history",
                    QueryParamType::Array(Box::new(QueryParamType::DateTime))
                ),
                ("note", QueryParamType::Value),
            ])
        );
        assert_eq!(
            declared_and_reparsed(&q_value(PropertyValue::DateTime(5)).unwrap(), "val"),
            QueryParamType::DateTime
        );
        assert!(matches!(
            q_value(PropertyValue::array(vec![
                PropertyValue::DateTime(1),
                PropertyValue::from("x"),
            ])),
            Err(QueryError::ParameterTypeMismatch { path, .. }) if path == "val[1]"
        ));

        let times = q_datetime_map(BTreeMap::from([
            ("start".to_string(), DateTime::from_millis(0)),
            ("end".to_string(), DateTime::from_millis(1)),
        ]))
        .unwrap();
        assert_eq!(
            declared_and_reparsed(&times, "times"),
            fields(vec![
                ("end", QueryParamType::DateTime),
                ("start", QueryParamType::DateTime),
            ])
        );
        assert!(matches!(
            q_datetime_map(BTreeMap::from([(
                "bad".to_string(),
                DateTime::from_millis(i64::MAX)
            )])),
            Err(QueryError::InvalidDateTimeParameter { path, .. }) if path == "times.bad"
        ));
    }

    /// A datetime under an empty key would need a declared field named "",
    /// which the server rejects, so `#[query]` fails with
    /// [`QueryError::EmptyObjectFieldName`] instead of panicking, wherever
    /// the empty key sits. Without datetimes the value stays untyped and
    /// keeps the empty key.
    #[test]
    fn empty_object_keys_holding_datetimes_fail_to_declare() {
        let dt = || PropertyValue::DateTime(0);
        let empty = |value: PropertyValue| PropertyValue::object(vec![("", value)]);
        let row = |entries: Vec<(&str, PropertyValue)>| {
            entries
                .into_iter()
                .map(|(key, value)| (key.to_string(), value))
                .collect::<ParamObject>()
        };

        // `#[query]` objects: the empty key holds the datetime, or sits
        // beside one and would be declared `value`.
        for obj in [
            row(vec![("", dt())]),
            row(vec![("", PropertyValue::from("x")), ("at", dt())]),
        ] {
            assert!(
                matches!(q_object(obj.clone()), Err(QueryError::EmptyObjectFieldName)),
                "{obj:?}"
            );
        }
        assert!(matches!(
            q_datetime_map(BTreeMap::from([(String::new(), DateTime::from_millis(0))])),
            Err(QueryError::EmptyObjectFieldName)
        ));
        // Rows of objects, alike or joined with a row missing the key.
        for rows in [
            vec![row(vec![("", dt())]), row(vec![("", dt())])],
            vec![row(vec![("", dt())]), row(vec![("at", dt())])],
        ] {
            assert!(
                matches!(q_rows(rows.clone()), Err(QueryError::EmptyObjectFieldName)),
                "{rows:?}"
            );
        }
        // Elements whose shapes differ fail on the empty key rather than
        // reporting a type mismatch: an object beside text, a nested object
        // beside text, and arrays whose objects conflict under the empty key.
        for value in [
            vec![empty(dt()), PropertyValue::from("x")],
            vec![
                PropertyValue::object(vec![("a", empty(dt()))]),
                PropertyValue::object(vec![("a", PropertyValue::from("x"))]),
            ],
            vec![
                PropertyValue::array(vec![empty(dt())]),
                PropertyValue::array(vec![PropertyValue::from("x")]),
            ],
            vec![
                PropertyValue::array(vec![empty(dt())]),
                PropertyValue::array(vec![empty(PropertyValue::array(vec![
                    PropertyValue::from("x"),
                ]))]),
            ],
        ] {
            let value = PropertyValue::array(value);
            assert!(
                matches!(
                    q_value(value.clone()),
                    Err(QueryError::EmptyObjectFieldName)
                ),
                "{value:?}"
            );
        }

        // Without a datetime, nothing is declared and the empty key is sent.
        let untyped = q_object(row(vec![("", PropertyValue::from("x"))])).unwrap();
        assert_eq!(
            declared_and_reparsed(&untyped, "obj"),
            QueryParamType::Object
        );
        let untyped_rows = q_rows(vec![row(vec![("", PropertyValue::from("x"))])]).unwrap();
        assert_eq!(
            declared_and_reparsed(&untyped_rows, "rows"),
            QueryParamType::Array(Box::new(QueryParamType::Object))
        );
    }

    /// Rows that differ only by omitted keys are accepted: a key missing
    /// from some rows is declared nullable, which the server accepts omitted
    /// and keeps omitted, so every row is sent and stored as given.
    #[test]
    fn rows_omitting_keys_declare_those_fields_nullable() {
        let fields = |fields: Vec<(&str, QueryParamType)>| {
            QueryParamType::Record(ObjectFields::new(fields).unwrap())
        };
        let nullable = |inner: QueryParamType| QueryParamType::Nullable(Box::new(inner));
        let row = |entries: Vec<(&str, PropertyValue)>| {
            entries
                .into_iter()
                .map(|(key, value)| (key.to_string(), value))
                .collect::<ParamObject>()
        };
        let named = |name: &str| ("name", PropertyValue::from(name));
        let at = |millis: i64| ("at", PropertyValue::DateTime(millis));

        // An omitted datetime, before, between and after set ones.
        let expected = QueryParamType::Array(Box::new(fields(vec![
            ("at", nullable(QueryParamType::DateTime)),
            ("name", QueryParamType::Value),
        ])));
        for rows in [
            vec![row(vec![named("a")]), row(vec![named("b"), at(1)])],
            vec![
                row(vec![named("a"), at(0)]),
                row(vec![named("b")]),
                row(vec![named("c"), at(2)]),
            ],
            vec![row(vec![named("a"), at(0)]), row(vec![named("b")])],
            // Omitted in one row and null in another.
            vec![
                row(vec![named("a"), ("at", PropertyValue::Null)]),
                row(vec![named("b")]),
                row(vec![named("c"), at(2)]),
            ],
        ] {
            let request = q_rows(rows.clone()).unwrap();
            assert_eq!(declared_and_reparsed(&request, "rows"), expected);
            // Each row is sent as given: an omitted key stays omitted, and a
            // set datetime stays a datetime.
            let QueryValue::Array(sent) = &request.parameters().unwrap()["rows"] else {
                panic!("rows are an array");
            };
            for (sent, given) in sent.iter().zip(&rows) {
                let QueryValue::Object(sent) = sent else {
                    panic!("each row is an object");
                };
                assert_eq!(
                    sent.keys().collect::<Vec<_>>(),
                    given.keys().collect::<Vec<_>>()
                );
                let given_at = given.get("at").map(|at| match at {
                    PropertyValue::DateTime(millis) => QueryValue::DateTime(*millis),
                    _ => QueryValue::Null,
                });
                assert_eq!(sent.get("at"), given_at.as_ref());
            }
        }

        // An omitted key without datetimes is declared nullable `value`, and
        // so is one that is only ever null or omitted.
        let request = q_rows(vec![
            row(vec![named("a"), at(0), ("note", PropertyValue::from("x"))]),
            row(vec![named("b"), at(1), ("gone", PropertyValue::Null)]),
        ])
        .unwrap();
        assert_eq!(
            declared_and_reparsed(&request, "rows"),
            QueryParamType::Array(Box::new(fields(vec![
                ("at", QueryParamType::DateTime),
                ("gone", nullable(QueryParamType::Value)),
                ("name", QueryParamType::Value),
                ("note", nullable(QueryParamType::Value)),
            ])))
        );

        // Nested objects: an omitted inner key, and an omitted inner object.
        let audited = |seen: Option<i64>| {
            (
                "audit",
                PropertyValue::object(
                    seen.map(|millis| ("seen_at", PropertyValue::DateTime(millis))),
                ),
            )
        };
        let request = q_rows(vec![
            row(vec![named("a"), at(0), audited(Some(5))]),
            row(vec![named("b"), at(1), audited(None)]),
            row(vec![named("c"), at(2)]),
        ])
        .unwrap();
        assert_eq!(
            declared_and_reparsed(&request, "rows"),
            QueryParamType::Array(Box::new(fields(vec![
                ("at", QueryParamType::DateTime),
                (
                    "audit",
                    nullable(fields(vec![(
                        "seen_at",
                        nullable(QueryParamType::DateTime)
                    )]))
                ),
                ("name", QueryParamType::Value),
            ])))
        );

        // A conflict under an omitted-elsewhere key still names its path.
        assert!(matches!(
            q_rows(vec![
                row(vec![named("a"), audited(Some(5))]),
                row(vec![named("b")]),
                row(vec![named("c"), ("audit", PropertyValue::object(vec![("seen_at", PropertyValue::from("x"))]))]),
            ]),
            Err(QueryError::ParameterTypeMismatch { path, expected, .. })
                if path == "rows[2].audit.seen_at" && expected == QueryParamType::DateTime
        ));
    }

    #[test]
    fn bytes_param_returns_error_without_panicking() {
        // Bytes cannot be represented by the query JSON route
        // and the generated callable reports that contract violation.
        assert!(matches!(
            q_bytes(vec![1, 2, 3]),
            Err(QueryError::UnsupportedBytesParameter(name)) if name == "blob"
        ));
    }

    // ---- Group 2: Predicate JSON ------------------------------------------

    #[test]
    fn predicate_literal_json_uses_ast_shape() {
        assert_eq!(
            simd_json::to_string(&Predicate::eq("username", "alice")).unwrap(),
            r#"{"eq":{"left":{"property":"username"},"right":{"constant":{"string":"alice"}}}}"#
        );
        assert_eq!(
            simd_json::to_string(&Predicate::gt("score", 10i64)).unwrap(),
            r#"{"gt":{"left":{"property":"score"},"right":{"constant":{"i64":10}}}}"#
        );
        assert_eq!(
            simd_json::to_string(&Predicate::between("age", 18i64, 65i64)).unwrap(),
            r#"{"between":{"value":{"property":"age"},"min":{"constant":{"i64":18}},"max":{"constant":{"i64":65}}}}"#
        );
    }

    #[test]
    fn predicate_param_json_uses_param_exprs() {
        assert_eq!(
            simd_json::to_string(&Predicate::eq("username", Expr::param("name"))).unwrap(),
            r#"{"eq":{"left":{"property":"username"},"right":{"param":"name"}}}"#
        );
        assert_eq!(
            simd_json::to_string(&Predicate::lte("score", Expr::param("max"))).unwrap(),
            r#"{"lte":{"left":{"property":"score"},"right":{"param":"max"}}}"#
        );
        assert_eq!(
            simd_json::to_string(&Predicate::between("age", Expr::param("lo"), 65i64)).unwrap(),
            r#"{"between":{"value":{"property":"age"},"min":{"param":"lo"},"max":{"constant":{"i64":65}}}}"#
        );
    }

    #[test]
    fn predicate_json_round_trips() {
        for predicate in [
            Predicate::eq("username", "alice"),
            Predicate::eq("username", Expr::param("name")),
            Predicate::between("age", Expr::param("lo"), 65i64),
        ] {
            let json = simd_json::to_string(&predicate).unwrap();
            let back: Predicate = simd_json::from_reader(json.as_bytes()).unwrap();
            assert_eq!(predicate, back);
        }
    }

    // ---- Group 3: SourcePredicate JSON -------------------------------------

    #[test]
    fn source_predicate_literal_json_uses_ast_shape() {
        assert_eq!(
            simd_json::to_string(&SourcePredicate::eq("username", "alice")).unwrap(),
            r#"{"eq":{"left":{"property":"username"},"right":{"constant":{"string":"alice"}}}}"#
        );
        assert_eq!(
            simd_json::to_string(&SourcePredicate::gt("score", 10i64)).unwrap(),
            r#"{"gt":{"left":{"property":"score"},"right":{"constant":{"i64":10}}}}"#
        );
        assert_eq!(
            simd_json::to_string(&SourcePredicate::between("age", 18i64, 65i64)).unwrap(),
            r#"{"between":{"value":{"property":"age"},"min":{"constant":{"i64":18}},"max":{"constant":{"i64":65}}}}"#
        );
    }

    #[test]
    fn source_predicate_param_json_uses_param_exprs() {
        assert_eq!(
            simd_json::to_string(&SourcePredicate::eq("username", Expr::param("name"))).unwrap(),
            r#"{"eq":{"left":{"property":"username"},"right":{"param":"name"}}}"#
        );
        assert_eq!(
            simd_json::to_string(&SourcePredicate::lte("score", Expr::param("max"))).unwrap(),
            r#"{"lte":{"left":{"property":"score"},"right":{"param":"max"}}}"#
        );
        assert_eq!(
            simd_json::to_string(&SourcePredicate::between("age", Expr::param("lo"), 65i64))
                .unwrap(),
            r#"{"between":{"value":{"property":"age"},"min":{"param":"lo"},"max":{"constant":{"i64":65}}}}"#
        );
    }

    #[test]
    fn source_predicate_json_round_trips() {
        for sp in [
            SourcePredicate::eq("username", "alice"),
            SourcePredicate::eq("username", Expr::param("name")),
            SourcePredicate::between("age", Expr::param("lo"), 65i64),
        ] {
            let json = simd_json::to_string(&sp).unwrap();
            let back: SourcePredicate = simd_json::from_reader(json.as_bytes()).unwrap();
            assert_eq!(sp, back);
        }
    }

    // ---- Group 4: full query AST, literal vs param (self-contained) --------

    #[test]
    fn query_ast_literal_vs_param_json() {
        let literal = read_batch()
            .var_as(
                "user",
                g().n_where(SourcePredicate::eq("username", "alice")),
            )
            .returning(["user"]);
        let literal_json = simd_json::to_string(&literal).unwrap();
        assert!(
            literal_json.contains(r#""root":{"nodes_where":{"predicate":{"eq":{"left":{"property":"username"},"right":{"constant":{"string":"alice"}}}}}}"#),
            "literal nodes_where AST changed shape: {literal_json}"
        );
        assert!(!literal_json.contains("steps"));

        let param = read_batch()
            .var_as(
                "user",
                g().n_where(SourcePredicate::eq("username", Expr::param("name"))),
            )
            .returning(["user"]);
        let param_json = simd_json::to_string(&param).unwrap();
        assert!(
            param_json.contains(r#""root":{"nodes_where":{"predicate":{"eq":{"left":{"property":"username"},"right":{"param":"name"}}}}}}"#),
            "param nodes_where AST missing param expression: {param_json}"
        );
    }

    #[test]
    fn row_binding_query_uses_public_sdk_prelude_ast_shape() {
        let query = read_batch()
            .var_as(
                "workloads",
                g().n_with_label("Service")
                    .bind("service")
                    .optional(sub().in_(Some("CREATES")).bind("deployment"))
                    .union(vec![
                        sub().in_(Some("MANAGES")).bind("owner"),
                        sub().out(Some("ROUTES_TO")).bind("workload"),
                    ])
                    .project_distinct_bindings(vec![
                        BindingProjection::binding("service", "$id", "service_id"),
                        BindingProjection::current("$id", "current_id"),
                        BindingProjection::coalesce(
                            vec![
                                BindingValueRef::binding("deployment", "$id"),
                                BindingValueRef::binding("owner", "$id"),
                                BindingValueRef::binding("workload", "$id"),
                            ],
                            "workload_id",
                        ),
                    ]),
            )
            .returning(["workloads"]);

        let json = simd_json::to_string(&query).unwrap();
        assert!(json.contains(r#""project_bindings""#));
        assert!(json.contains(r#""bind":{"input""#));
        assert!(json.contains(r#""name":"service""#));
        assert!(json.contains(r#""target":{"binding":"service"}"#));
        assert!(json.contains(r#""target":"current""#));
        assert!(json.contains(r#""coalesce""#));
        assert!(json.contains(r#""distinct":true"#));
        assert!(!json.contains("steps"));
    }

    #[test]
    fn nested_query_property_json() {
        let metadata = PropertyValue::object(vec![
            ("externalID", PropertyValue::from("some_id")),
            ("score", PropertyValue::from(20i64)),
            (
                "tags",
                PropertyValue::array(vec![
                    PropertyValue::from("alpha"),
                    PropertyValue::from(7i64),
                ]),
            ),
        ]);

        let write = write_batch()
            .var_as(
                "updated",
                g().add_n(
                    "User",
                    vec![
                        ("name", PropertyInput::from("john")),
                        ("metadata", PropertyInput::from(metadata)),
                    ],
                )
                .set_property("metadata", PropertyInput::param("metadata"))
                .value_map(Some(vec!["metadata.externalID"])),
            )
            .returning(["updated"]);
        let write_json = simd_json::to_string(&write).unwrap();
        assert!(
            write_json
                .contains(r#""metadata",{"value":{"object":{"externalID":{"string":"some_id"}"#),
            "AddN nested object value changed shape: {write_json}"
        );
        assert!(
            write_json.contains(r#""tags":{"array":[{"string":"alpha"},{"i64":7}]}"#),
            "AddN nested array value changed shape: {write_json}"
        );
        assert!(
            write_json.contains(r#""set_property":{"input":{"add_n""#)
                && write_json
                    .contains(r#""name":"metadata","value":{"expr":{"param":"metadata"}}"#),
            "SetProperty param changed shape: {write_json}"
        );
        assert!(
            write_json.contains(r#""value_map":{"input":{"set_property""#)
                && write_json.contains(r#""properties":["metadata.externalID"]"#),
            "filtered ValueMap dotted path changed shape: {write_json}"
        );

        let read = read_batch()
            .var_as(
                "users",
                g().n_where(SourcePredicate::and(vec![
                    SourcePredicate::eq("name", "john"),
                    SourcePredicate::eq("metadata.externalID", "some_id"),
                ]))
                .order_by("metadata.score", Order::Desc)
                .project(vec![
                    Projection::property("metadata.externalID", "external_id"),
                    Projection::expr("score_copy", Expr::prop("metadata.score")),
                ]),
            )
            .var_as(
                "external_ids",
                g().n_with_label("User").values(vec!["metadata.externalID"]),
            )
            .returning(["users", "external_ids"]);
        let read_json = simd_json::to_string(&read).unwrap();
        assert!(
            read_json.contains(r#""eq":{"left":{"property":"metadata.externalID"},"right":{"constant":{"string":"some_id"}}}"#),
            "dotted SourcePredicate changed shape: {read_json}"
        );
        assert!(
            read_json.contains(r#""order_by":{"input":{"nodes_where""#)
                && read_json.contains(r#""property":"metadata.score","order":"desc""#),
            "dotted OrderBy changed shape: {read_json}"
        );
        assert!(
            read_json.contains(r#""source":"metadata.externalID","alias":"external_id""#),
            "dotted property projection changed shape: {read_json}"
        );
        assert!(
            read_json.contains(r#""expr":{"property":"metadata.score"}"#),
            "dotted expression projection changed shape: {read_json}"
        );
        assert!(
            read_json.contains(r#""values":{"input":{"nodes_where""#)
                && read_json.contains(r#""properties":["metadata.externalID"]"#),
            "dotted Values changed shape: {read_json}"
        );
    }
}

#[cfg(test)]
mod client_tests {
    //! Tests for the `Client` / `QueryBuilder` request-building surface. These
    //! exercise everything up to (but not including) the network round-trip, so
    //! they need no running Helix instance. As a child module of the crate root
    //! they can read the builder's private fields directly.
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    struct Resp;

    #[cfg(feature = "embedded")]
    #[derive(Debug, Deserialize)]
    struct CountResp {
        users: u64,
    }

    fn sample_request() -> QueryRequest {
        QueryRequest::read(
            read_batch()
                .var_as(
                    "user",
                    g().n_where(SourcePredicate::eq("username", "alice")),
                )
                .returning(["user"]),
        )
    }

    #[cfg(feature = "embedded")]
    fn count_request() -> QueryRequest {
        QueryRequest::read(
            read_batch()
                .var_as("users", g().n_with_label("Missing").count())
                .returning(["users"]),
        )
    }

    fn write_request() -> QueryRequest {
        QueryRequest::write(
            write_batch()
                .var_as(
                    "created",
                    g().add_n("User", vec![("name", PropertyInput::from("Ada"))]),
                )
                .returning(["created"]),
        )
    }

    fn server_backend(client: &Client) -> &ServerClient {
        match &client.backend {
            ClientBackend::Server(server) => server,
            #[cfg(feature = "embedded")]
            ClientBackend::Embedded(_) => panic!("test expected server-mode client"),
        }
    }

    // ---- Client construction ------------------------------------------------

    #[test]
    fn new_defaults_to_localhost() {
        let client = Client::new(None).unwrap();
        let server = server_backend(&client);
        assert_eq!(server.url.as_str(), "http://localhost:6969/v2/query");
        assert!(server.api_key.is_none());
    }

    #[test]
    fn new_parses_custom_url() {
        let client = Client::new(Some("https://cluster.helix-db.com")).unwrap();
        assert_eq!(
            server_backend(&client).url.as_str(),
            "https://cluster.helix-db.com/v2/query"
        );
    }

    #[test]
    fn new_rejects_invalid_url() {
        let err = Client::new(Some("not a url")).unwrap_err();
        assert!(matches!(err, HelixError::InvalidURL(_)));
    }

    #[test]
    fn with_database_id_sets_and_clears() {
        let client = Client::new(None).unwrap().with_database_id(Some("db_123"));
        assert_eq!(
            server_backend(&client).database_id.as_deref(),
            Some("db_123")
        );

        let cleared = client.with_database_id(None);
        assert!(server_backend(&cleared).database_id.is_none());
    }

    #[test]
    fn with_api_key_sets_and_clears() {
        let client = Client::new(None).unwrap().with_api_key(Some("hx_secret"));
        assert_eq!(
            server_backend(&client).api_key.as_deref(),
            Some("hx_secret")
        );

        let cleared = client.with_api_key(None);
        assert!(server_backend(&cleared).api_key.is_none());
    }

    #[test]
    fn remote_errors_parse_new_legacy_future_and_fallback_contracts() {
        let cases = [
            (
                r#"{"error":"index_not_found","msg":"missing index"}"#,
                Some("index_not_found"),
                "missing index",
            ),
            (
                r#"{"error":"legacy message","code":"index_not_found"}"#,
                Some("index_not_found"),
                "legacy message",
            ),
            (
                r#"{"error":"legacy message","code":"index_not_found","message":"generic message"}"#,
                Some("index_not_found"),
                "legacy message",
            ),
            (
                r#"{"error":"future_code","msg":"future message"}"#,
                Some("future_code"),
                "future message",
            ),
            (
                r#"{"error":"message without a code"}"#,
                None,
                "message without a code",
            ),
            ("not JSON", None, "not JSON"),
            ("", None, "Bad Request"),
        ];

        for (body, expected_code, expected_details) in cases {
            let error = remote_error(StatusCode::BAD_REQUEST, body.to_string());
            assert_eq!(error.error_code(), expected_code);
            assert_eq!(error.remote_message(), Some(expected_details));
        }
    }

    #[test]
    fn remote_retryability_requires_an_explicit_boolean_true() {
        for (body, expected) in [
            (r#"{"error":"busy","retryable":true}"#, true),
            (r#"{"error":"unknown","retryable":false}"#, false),
            (r#"{"error":"malformed","retryable":"true"}"#, false),
            (r#"{"error":"missing"}"#, false),
        ] {
            assert_eq!(
                remote_error(StatusCode::SERVICE_UNAVAILABLE, body.to_owned()).is_retryable(),
                expected
            );
        }
    }

    // ---- Header assembly ----------------------------------------------------

    #[test]
    fn query_builder_starts_with_only_content_type() {
        let client = Client::new(None).unwrap();
        let builder = client.request_builder::<Resp>();
        assert_eq!(
            builder.headers[0],
            Some(("Content-Type", "application/json"))
        );
        assert!(builder.headers.iter().skip(1).all(Option::is_none));
    }

    #[test]
    fn header_toggles_populate_slots() {
        let client = Client::new(None).unwrap();
        let builder = client
            .request_builder::<Resp>()
            .writer_only()
            .warm_only()
            .should_await_durability(true);
        assert_eq!(builder.headers[1], Some(("x-helix-require-writer", "true")));
        assert_eq!(builder.headers[2], Some(("x-helix-warm", "true")));
        assert_eq!(builder.headers[3], Some(("x-helix-await-durable", "true")));
    }

    #[test]
    fn should_await_durability_false_sends_false() {
        let client = Client::new(None).unwrap();
        let builder = client
            .request_builder::<Resp>()
            .should_await_durability(false);
        assert_eq!(builder.headers[3], Some(("x-helix-await-durable", "false")));
    }

    // ---- Query attachment ---------------------------------------------------

    #[test]
    fn query_builder_attaches_query_request() {
        let client = Client::new(None).unwrap();
        let query = sample_request();
        let request = client.request_builder::<Resp>().query(query.clone());
        assert_eq!(request.query, query);
    }

    // ---- Request routing (exercises the real `send()` path) -----------------

    #[derive(serde::Deserialize)]
    struct EmptyResp {}

    /// Spawn a one-shot HTTP server on a random port. Returns its base URL and a
    /// handle that resolves to the request-target (path) of the first request
    /// and its lowercased head.
    async fn spawn_capture_server(
        status: u16,
        body: &str,
    ) -> (String, tokio::task::JoinHandle<(String, String)>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let body = body.to_string();
        let handle = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let n = socket.read(&mut buf).await.unwrap();
            let head = String::from_utf8_lossy(&buf[..n]).to_lowercase();
            let request_line = head.lines().next().unwrap().to_string();
            // `METHOD <target> HTTP/1.1` -> the target.
            let target = request_line.split_whitespace().nth(1).unwrap().to_string();
            let resp = format!(
                "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(resp.as_bytes()).await.unwrap();
            (target, head)
        });
        (base, handle)
    }

    #[tokio::test]
    async fn cypher_routes_and_preserves_lossless_values() {
        let (base, handle) = spawn_capture_server(
            200,
            r#"{"columns":["x"],"rows":[[{"$type":"integer","value":"9223372036854775807"}]]}"#,
        )
        .await;
        let result = Client::new(Some(&base))
            .unwrap()
            .cypher(
                "RETURN $x AS x",
                std::collections::BTreeMap::from([("x".into(), serde_json::json!(i64::MAX))]),
                Some("parameter"),
            )
            .await
            .unwrap();
        assert_eq!(handle.await.unwrap().0, "/v2/cypher");
        assert_eq!(result.columns, vec!["x"]);
        assert_eq!(result.rows[0][0]["value"], "9223372036854775807");
    }

    #[tokio::test]
    async fn cypher_sends_request_options_api_key_and_database_id() {
        let (base, handle) = spawn_capture_server(200, r#"{"columns":[],"rows":[]}"#).await;
        let client = Client::new(Some(&base))
            .unwrap()
            .with_api_key(Some("hx_key"))
            .with_database_id(Some("db_123"));
        client
            .request_builder::<()>()
            .writer_only()
            .should_await_durability(true)
            .cypher("CREATE (:N)", std::collections::BTreeMap::new(), None)
            .send()
            .await
            .unwrap();
        let (target, head) = handle.await.unwrap();
        assert_eq!(target, "/v2/cypher");
        for header in [
            "authorization: bearer hx_key",
            "x-helix-database-id: db_123",
            "x-helix-require-writer: true",
            "x-helix-await-durable: true",
        ] {
            assert!(head.contains(header), "missing {header}: {head}");
        }
    }

    #[tokio::test]
    async fn explain_query_posts_to_the_explain_route() {
        let (base, handle) = spawn_capture_server(
            200,
            r#"{"accesses":[{"element":"edge","label":"REL","strategy":"equality_index","bounded":false,"indexes":[{"kind":"equality","property":"stableKey","unique":false}],"residual_predicates":["namespace = ?"]}],"insights":[],"statistics":{"node_scans":0,"edge_scans":0,"index_lookups":1,"vector_searches":0,"fulltext_searches":0,"max_traversal_depth":0}}"#,
        )
        .await;
        let request = QueryRequest::read(
            read_batch()
                .var_as(
                    "e",
                    g().e_with_label("REL")
                        .has("namespace", "ns")
                        .has("stableKey", "k1"),
                )
                .returning(["e"]),
        );
        let plan = Client::new(Some(&base))
            .unwrap()
            .with_database_id(Some("db_123"))
            .explain_query(request)
            .await
            .unwrap();
        let (target, head) = handle.await.unwrap();
        assert_eq!(target, "/v2/query/explain");
        assert!(head.contains("x-helix-database-id: db_123"), "{head}");
        assert_eq!(plan["accesses"][0]["strategy"], "equality_index");
        assert_eq!(
            plan["accesses"][0]["residual_predicates"],
            serde_json::json!(["namespace = ?"])
        );
    }

    #[tokio::test]
    async fn explain_cypher_posts_to_the_explain_route() {
        let (base, handle) =
            spawn_capture_server(200, r#"{"effect":"Write","operators":[]}"#).await;
        let plan = Client::new(Some(&base))
            .unwrap()
            .with_database_id(Some("db_123"))
            .explain_cypher(
                "CREATE (:N)",
                std::collections::BTreeMap::new(),
                Some("plan"),
            )
            .await
            .unwrap();
        let (target, head) = handle.await.unwrap();
        assert_eq!(target, "/v2/cypher/explain");
        assert!(head.contains("x-helix-database-id: db_123"), "{head}");
        assert_eq!(plan, serde_json::json!({"effect":"Write","operators":[]}));
    }

    #[tokio::test]
    async fn warm_cypher_no_content_is_success() {
        for explain in [false, true] {
            let (base, handle) = spawn_capture_server(204, "").await;
            let client = Client::new(Some(&base)).unwrap();
            let request = client.request_builder::<()>().warm_only().cypher(
                "MATCH (n) RETURN n",
                std::collections::BTreeMap::new(),
                None,
            );
            if explain {
                assert_eq!(request.explain().await.unwrap(), serde_json::Value::Null);
            } else {
                let response = request.send().await.unwrap();
                assert!(response.columns.is_empty() && response.rows.is_empty());
            }
            let (_, head) = handle.await.unwrap();
            assert!(head.contains("x-helix-warm: true"), "{head}");
        }
    }

    #[tokio::test]
    async fn cypher_diagnostics_are_remote_errors() {
        let body = r#"{"error":"syntax_error","msg":"unexpected end","details":{"detail":"unexpected_end","phase":"compile","span":null}}"#;
        let (base, handle) = spawn_capture_server(400, body).await;
        let error = Client::new(Some(&base))
            .unwrap()
            .cypher("RETURN (", std::collections::BTreeMap::new(), None)
            .await
            .expect_err("a Cypher diagnostic is a remote error");
        assert_eq!(handle.await.unwrap().0, "/v2/cypher");
        assert_eq!(error.status_code(), Some(400));
        assert_eq!(error.remote_code(), Some("syntax_error"));
        assert_eq!(error.remote_message(), Some("unexpected end"));
    }

    #[tokio::test]
    async fn sql_routes_bodies_and_explains() {
        let client = Client::new(Some("http://localhost:6969")).unwrap();
        let mappings = SqlMappings::default()
            .table("people", "Person")
            .join_column("people.team_id", "MEMBER_OF");
        let request = client.request_builder::<()>().sql(
            "SELECT 1",
            vec![serde_json::json!(i64::MAX)],
            &mappings,
            Some("named"),
        );
        assert_eq!(request.language, Language::Sql);
        assert_eq!(
            request.body,
            serde_json::json!({
                "query": "SELECT 1",
                "parameters": [i64::MAX],
                "query_name": "named",
                "mappings": {"tables": {"people": "Person"}, "join_columns": {"people.team_id": "MEMBER_OF"}},
            })
        );
        let named = client.request_builder::<()>().sql(
            "SELECT :n",
            std::collections::BTreeMap::from([("n".into(), serde_json::json!(1))]),
            &SqlMappings::default(),
            None,
        );
        assert_eq!(
            named.body,
            serde_json::json!({"query": "SELECT :n", "parameters": {"n": 1}, "query_name": null, "mappings": {}})
        );

        let (base, handle) = spawn_capture_server(200, r#"{"columns":["n"],"rows":[[1]]}"#).await;
        let response = Client::new(Some(&base))
            .unwrap()
            .with_database_id(Some("db_123"))
            .sql("SELECT 1 AS n", SqlParameters::default(), &mappings, None)
            .await
            .unwrap();
        let (target, head) = handle.await.unwrap();
        assert_eq!(target, "/v2/sql");
        assert!(head.contains("x-helix-database-id: db_123"), "{head}");
        assert_eq!(response.rows, vec![vec![serde_json::json!(1)]]);

        let (base, handle) = spawn_capture_server(200, r#"{"effect":"Read","operators":[]}"#).await;
        let plan = Client::new(Some(&base))
            .unwrap()
            .explain_sql("SELECT 1", SqlParameters::default(), &mappings, None)
            .await
            .unwrap();
        assert_eq!(handle.await.unwrap().0, "/v2/sql/explain");
        assert_eq!(plan["effect"], "Read");

        for explain in [false, true] {
            let (base, handle) = spawn_capture_server(204, "").await;
            let client = Client::new(Some(&base)).unwrap();
            let request = client.request_builder::<()>().warm_only().sql(
                "SELECT 1",
                SqlParameters::default(),
                &SqlMappings::default(),
                None,
            );
            if explain {
                assert_eq!(request.explain().await.unwrap(), serde_json::Value::Null);
            } else {
                let response = request.send().await.unwrap();
                assert!(response.columns.is_empty() && response.rows.is_empty());
            }
            let (_, head) = handle.await.unwrap();
            assert!(head.contains("x-helix-warm: true"), "{head}");
        }

        let body = r#"{"error":"unsupported_feature","msg":"no subqueries","details":{"detail":"procedures_and_subqueries","phase":"compile","span":null}}"#;
        let (base, handle) = spawn_capture_server(400, body).await;
        let error = Client::new(Some(&base))
            .unwrap()
            .sql(
                "SELECT (SELECT 1)",
                SqlParameters::default(),
                &SqlMappings::default(),
                None,
            )
            .await
            .expect_err("a SQL diagnostic is a remote error");
        assert_eq!(handle.await.unwrap().0, "/v2/sql");
        assert_eq!(error.status_code(), Some(400));
        assert_eq!(error.remote_code(), Some("unsupported_feature"));
    }

    #[tokio::test]
    async fn native_queries_send_the_database_id() {
        let (base, handle) = spawn_capture_server(200, "{}").await;
        let client = Client::new(Some(&base))
            .unwrap()
            .with_database_id(Some("db_123"));
        let _: EmptyResp = client.query(sample_request()).send().await.unwrap();
        let (target, head) = handle.await.unwrap();
        assert_eq!(target, "/v2/query");
        assert!(head.contains("x-helix-database-id: db_123"), "{head}");
    }

    async fn request_remote_error(status: u16, body: &str) -> HelixError {
        let (base, handle) = spawn_capture_server(status, body).await;
        let client = Client::new(Some(&base)).unwrap();
        let error = client
            .query::<serde_json::Value>(sample_request())
            .send()
            .await
            .expect_err("non-success response should return a remote error");
        assert_eq!(handle.await.unwrap().0, "/v2/query");
        error
    }

    #[tokio::test]
    async fn query_posts_to_v2_query() {
        let (base, handle) = spawn_capture_server(200, "{}").await;
        let client = Client::new(Some(&base)).unwrap();
        let _: EmptyResp = client.query(sample_request()).send().await.unwrap();
        assert_eq!(handle.await.unwrap().0, "/v2/query");
    }

    #[tokio::test]
    async fn warm_no_content_is_success() {
        let (base, handle) = spawn_capture_server(204, "").await;
        let client = Client::new(Some(&base)).unwrap();
        client
            .request_builder::<()>()
            .warm_only()
            .query(sample_request())
            .send()
            .await
            .unwrap();
        assert_eq!(handle.await.unwrap().0, "/v2/query");
    }

    #[tokio::test]
    async fn empty_ok_response_is_a_serialization_error() {
        let (base, handle) = spawn_capture_server(200, "").await;
        let client = Client::new(Some(&base)).unwrap();
        let error = client
            .query::<()>(sample_request())
            .send()
            .await
            .expect_err("an empty 200 response must not decode as JSON null");
        assert!(matches!(error, HelixError::SerializationError(_)));
        assert_eq!(handle.await.unwrap().0, "/v2/query");
    }

    #[tokio::test]
    async fn remote_error_preserves_structured_response() {
        let body =
            r#"{"error":"write conflict","code":"write_conflict","details":{"retryable":true}}"#;
        let error = request_remote_error(409, body).await;

        assert_eq!(error.status_code(), Some(409));
        assert_eq!(error.remote_code(), Some("write_conflict"));
        assert_eq!(error.remote_message(), Some("write conflict"));
        assert_eq!(
            error.remote_details(),
            Some(&serde_json::json!({"retryable": true}))
        );
        assert_eq!(error.raw_response_body(), Some(body));
        // Only the transaction conflict code is a conflict, whatever the status.
        assert!(!error.is_conflict());
        assert!(!error.is_rate_limited());
        assert_eq!(error.retryable(), None);
        assert!(!error.is_retryable());
    }

    #[tokio::test]
    async fn only_transaction_conflicts_are_conflicts_among_409s() {
        let error = request_remote_error(
            409,
            r#"{"error":"transaction_conflict","msg":"retry","retryable":true}"#,
        )
        .await;
        assert!(error.is_conflict());
        assert!(error.is_retryable());

        let error = request_remote_error(
            409,
            r#"{"error":"unique_constraint_violation","msg":"taken","retryable":false}"#,
        )
        .await;
        assert_eq!(error.status_code(), Some(409));
        assert_eq!(error.remote_code(), Some("unique_constraint_violation"));
        assert!(!error.is_conflict());
        assert_eq!(error.retryable(), Some(false));
        assert!(!error.is_retryable());
    }

    #[tokio::test]
    async fn direct_and_hosted_unknown_write_outcomes_are_terminal_and_sent_once() {
        for (body, expected_code) in [
            (
                r#"{"error":"writer_fenced_commit_outcome_unknown","msg":"write outcome is unknown","retryable":false}"#,
                "writer_fenced_commit_outcome_unknown",
            ),
            (
                r#"{"error":"write_outcome_unknown","msg":"write outcome is unknown; the operation was not replayed","retryable":false}"#,
                "write_outcome_unknown",
            ),
            // Helix Cloud gateways before the shared envelope.
            (
                r#"{"code":"WRITE_OUTCOME_UNKNOWN","error":"write outcome is unknown","retryable":false}"#,
                "WRITE_OUTCOME_UNKNOWN",
            ),
        ] {
            let (base, handle) = spawn_capture_server(503, body).await;
            let client = Client::new(Some(&base)).unwrap();
            let error = client
                .query::<serde_json::Value>(write_request())
                .send()
                .await
                .expect_err("unknown write outcome must be terminal");

            assert_eq!(handle.await.unwrap().0, "/v2/query");
            assert_eq!(error.remote_code(), Some(expected_code));
            assert_eq!(error.retryable(), Some(false));
            assert!(!error.is_conflict());
            assert!(!error.is_retryable());
        }
    }

    #[tokio::test]
    async fn lost_response_gateway_probe() {
        let Ok(base_url) = std::env::var("HELIX_LOST_RESPONSE_GATEWAY_URL") else {
            return;
        };
        let probe_id =
            std::env::var("HELIX_LOST_RESPONSE_PROBE_ID").expect("lost-response probe ID");
        let request = QueryRequest::write(
            write_batch()
                .var_as(
                    "created",
                    g().add_n(
                        "LostResponseProbe",
                        vec![("business_id", PropertyInput::from(probe_id))],
                    ),
                )
                .returning(["created"]),
        );
        let api_key = std::env::var("HELIX_LOST_RESPONSE_API_KEY").ok();
        let error = Client::new(Some(&base_url))
            .unwrap()
            .with_api_key(api_key.as_deref())
            .query::<serde_json::Value>(request)
            .send()
            .await
            .expect_err("lost response must be terminal");

        assert_eq!(error.status_code(), Some(503));
        assert_eq!(error.remote_code(), Some("write_outcome_unknown"));
        assert_eq!(error.retryable(), Some(false));
        assert!(!error.is_conflict());
        assert!(!error.is_retryable());
    }

    #[tokio::test]
    async fn remote_error_preserves_status_matrix() {
        for status in [400, 401, 403, 409, 429, 503] {
            let body = format!(r#"{{"message":"status {status}","code":"test_error"}}"#);
            let error = request_remote_error(status, &body).await;

            assert_eq!(error.status_code(), Some(status));
            assert_eq!(error.remote_code(), Some("test_error"));
            assert_eq!(
                error.remote_message(),
                Some(format!("status {status}").as_str())
            );
            assert_eq!(error.raw_response_body(), Some(body.as_str()));
            assert!(!error.is_conflict());
            assert_eq!(error.is_rate_limited(), status == 429);
        }
    }

    #[tokio::test]
    async fn index_backpressure_is_retryable_rate_limiting() {
        let body = r#"{"error":"index_backpressure","msg":"index backpressure","retryable":true}"#;
        let error = request_remote_error(429, body).await;

        assert_eq!(error.remote_code(), Some("index_backpressure"));
        assert!(error.is_rate_limited());
        assert!(error.is_retryable());
        assert!(error.is_index_backpressure());
        assert!(!error.is_conflict());
    }

    #[test]
    fn search_consistency_serializes_only_when_eventual() {
        let strong = QueryRequest::read(read_batch());
        assert!(!strong
            .to_json_string()
            .unwrap()
            .contains("search_consistency"));
        let eventual = QueryRequest::read(read_batch())
            .with_search_consistency(SearchConsistency::Eventual)
            .unwrap();
        assert!(eventual
            .to_json_string()
            .unwrap()
            .contains(r#""search_consistency":"eventual""#));
        assert!(QueryRequest::write(write_batch())
            .with_search_consistency(SearchConsistency::Eventual)
            .is_err());
    }

    #[tokio::test]
    async fn remote_error_keeps_unstructured_body() {
        let error = request_remote_error(500, "upstream failed").await;

        assert_eq!(error.status_code(), Some(500));
        assert_eq!(error.remote_code(), None);
        assert_eq!(error.remote_message(), Some("upstream failed"));
        assert_eq!(error.remote_details(), None);
        assert_eq!(error.raw_response_body(), Some("upstream failed"));
    }

    #[tokio::test]
    async fn remote_error_keeps_valid_fields_from_partially_invalid_json() {
        let body = r#"{"message":"","error":"write conflict","code":42,"details":null}"#;
        let error = request_remote_error(409, body).await;

        assert_eq!(error.remote_code(), None);
        assert_eq!(error.remote_message(), Some("write conflict"));
        assert_eq!(error.remote_details(), Some(&serde_json::Value::Null));
        assert_eq!(error.raw_response_body(), Some(body));
    }

    #[tokio::test]
    async fn remote_error_uses_status_reason_for_empty_body() {
        let error = request_remote_error(503, "").await;

        assert_eq!(error.remote_message(), Some("Service Unavailable"));
        assert_eq!(error.raw_response_body(), Some(""));
        assert_eq!(
            error.to_string(),
            "Got Error from server: Service Unavailable"
        );
    }

    // ---- Embedded execution -------------------------------------------------

    #[cfg(feature = "embedded")]
    #[tokio::test]
    async fn embedded_client_query_executes_against_in_memory_db() {
        let client = Client::open(HelixDbSource::InMemory {
            database: "rust-sdk-embedded-query".to_string(),
        })
        .await
        .expect("embedded client should open");

        let response: CountResp = client
            .query(count_request())
            .send()
            .await
            .expect("embedded query should execute");

        assert_eq!(response.users, 0);
    }

    #[cfg(feature = "embedded")]
    #[tokio::test]
    async fn embedded_client_opens_with_resized_slate_memory_cache() {
        let source = HelixDbSource::InMemory {
            database: "rust-sdk-embedded-slate-cache".to_string(),
        };
        let config = source.embedded_default_config();
        let CacheMode::Memory {
            slate_db: default_slate_db,
            slate_warm,
            fts,
        } = config.cache().mode().clone()
        else {
            panic!("embedded in-memory sources use CacheMode::Memory");
        };
        let slate_db = SlateMemoryCacheConfig::try_new(
            default_slate_db.block_bytes() * 4,
            default_slate_db.metadata_bytes() * 4,
        )
        .expect("cache capacities are nonzero");
        let cache = config.cache().clone().with_mode(CacheMode::Memory {
            slate_db,
            slate_warm,
            fts,
        });

        let client = Client::open_with_config(source, config.with_cache(cache.clone()))
            .await
            .expect("embedded client should open with a resized cache");

        let ClientBackend::Embedded(db) = &client.backend else {
            panic!("open_with_config should build an embedded client");
        };
        assert_eq!(db.config().db().cache(), &cache);
    }

    #[cfg(feature = "embedded")]
    #[tokio::test]
    async fn embedded_cypher_explains_without_writing_and_rejects_server_options() {
        let client = Client::open(HelixDbSource::InMemory {
            database: "rust-sdk-embedded-cypher".to_string(),
        })
        .await
        .expect("embedded client should open");

        let plan = client
            .explain_cypher("CREATE (:Planned)", std::collections::BTreeMap::new(), None)
            .await
            .expect("embedded explain should plan");
        assert!(plan["operators"].is_array());
        let count = client
            .cypher(
                "MATCH (n:Planned) RETURN count(n) AS n",
                std::collections::BTreeMap::new(),
                None,
            )
            .await
            .expect("embedded Cypher should execute");
        assert_eq!(count.rows, vec![vec![serde_json::json!(0)]]);

        let error = client
            .request_builder::<()>()
            .writer_only()
            .cypher("RETURN 1", std::collections::BTreeMap::new(), None)
            .send()
            .await
            .expect_err("server options need a server");
        assert!(matches!(error, HelixError::InvalidRequest { .. }));
        client.close().await.unwrap();
    }

    #[cfg(feature = "embedded")]
    #[tokio::test]
    async fn embedded_query_explain_reports_accesses_and_does_not_write() {
        let client = Client::open(HelixDbSource::InMemory {
            database: "rust-sdk-embedded-query-explain".to_string(),
        })
        .await
        .expect("embedded client should open");

        let read_request = QueryRequest::read(
            read_batch()
                .var_as(
                    "edges",
                    g().e_with_label("REL")
                        .has("namespace", "ns-a")
                        .has("stableKey", "k-1"),
                )
                .returning(["edges"]),
        );
        let plan = client
            .explain_query(read_request)
            .await
            .expect("embedded explain_query should plan");
        assert_eq!(plan["accesses"][0]["strategy"], "label_scan");
        assert_eq!(plan["accesses"][0]["element"], "edge");
        assert_eq!(plan["accesses"][0]["label"], "REL");

        let write_request = QueryRequest::write(
            write_batch()
                .var_as(
                    "n",
                    g().add_n(
                        "PlannedNode",
                        vec![("stableKey", PropertyInput::from("should-not-exist"))],
                    ),
                )
                .returning(["n"]),
        );
        client
            .explain_query(write_request)
            .await
            .expect("explaining a write batch should succeed");
        let count_request = QueryRequest::read(
            read_batch()
                .var_as("count", g().n_with_label("PlannedNode").count())
                .returning(["count"]),
        );
        let response: serde_json::Value = client
            .query(count_request)
            .send()
            .await
            .expect("count read should succeed");
        assert_eq!(response["count"], serde_json::json!(0));

        let error = client
            .request_builder::<serde_json::Value>()
            .writer_only()
            .query(QueryRequest::read(
                read_batch()
                    .var_as("n", g().n_with_label("PlannedNode"))
                    .returning(["n"]),
            ))
            .explain()
            .await
            .expect_err("server options need a server");
        assert!(matches!(error, HelixError::InvalidRequest { .. }));
        client.close().await.unwrap();
    }

    #[cfg(feature = "embedded")]
    #[tokio::test]
    async fn embedded_sql_executes_explains_and_rejects_server_options() {
        let client = Client::open(HelixDbSource::InMemory {
            database: "rust-sdk-embedded-sql".to_string(),
        })
        .await
        .expect("embedded client should open");
        let mappings = SqlMappings::default().table("people", "Person");

        let plan = client
            .explain_sql(
                "INSERT INTO people (name) VALUES (?)",
                vec![serde_json::json!("Planned")],
                &mappings,
                None,
            )
            .await
            .expect("embedded SQL explain should plan");
        assert_eq!(plan["effect"], "Write");
        let inserted = client
            .sql(
                "INSERT INTO people (name, score) VALUES (?, ?) RETURNING name, score",
                vec![serde_json::json!("Ada"), serde_json::json!(i64::MAX)],
                &mappings,
                None,
            )
            .await
            .expect("embedded SQL should insert");
        assert_eq!(inserted.columns, ["name", "score"]);
        assert_eq!(inserted.rows[0][1]["value"], "9223372036854775807");
        let names = client
            .sql(
                "SELECT p.name FROM people p WHERE p.name <> :skip",
                std::collections::BTreeMap::from([("skip".into(), serde_json::json!("x"))]),
                &mappings,
                Some("names"),
            )
            .await
            .expect("embedded SQL should read");
        assert_eq!(names.rows, vec![vec![serde_json::json!("Ada")]]);

        let error = client
            .sql(
                "SELECT (SELECT 1)",
                SqlParameters::default(),
                &mappings,
                None,
            )
            .await
            .expect_err("subqueries are rejected");
        assert!(
            matches!(&error, HelixError::EmbeddedError { code, .. } if code == "unsupported_feature:compile:procedures_and_subqueries"),
            "{error:?}"
        );
        let error = client
            .request_builder::<()>()
            .writer_only()
            .sql("SELECT 1", SqlParameters::default(), &mappings, None)
            .explain()
            .await
            .expect_err("server options need a server");
        assert!(matches!(error, HelixError::InvalidRequest { .. }));
        client.close().await.unwrap();
    }

    #[cfg(feature = "embedded")]
    #[tokio::test]
    async fn embedded_reader_rejects_write_request() {
        let root = tempfile::tempdir().expect("tempdir should be created");
        let source = HelixDbSource::Disk {
            root: root.path().to_path_buf(),
            database: "rust-sdk-reader".to_string(),
        };
        let writer = HelixDB::open(source.clone())
            .await
            .expect("writer DB should initialize disk database");
        writer.close().await.expect("writer should close cleanly");
        let client = Client::open_reader(source)
            .await
            .expect("embedded reader client should open");

        let err = client
            .query::<serde_json::Value>(write_request())
            .send()
            .await
            .expect_err("embedded reader should reject writes");

        assert!(matches!(err, HelixError::EmbeddedError { .. }));
        assert_eq!(err.error_code(), Some("writer_mode_required"));
        assert!(err.to_string().contains("writer mode"));
    }

    #[cfg(feature = "embedded")]
    #[tokio::test]
    async fn embedded_client_rejects_server_options() {
        let client = Client::open(HelixDbSource::InMemory {
            database: "rust-sdk-server-options".to_string(),
        })
        .await
        .expect("embedded client should open");

        let err = client
            .request_builder::<Resp>()
            .writer_only()
            .query(sample_request())
            .send()
            .await
            .expect_err("server options should require server mode");

        assert!(matches!(err, HelixError::InvalidRequest { .. }));
        assert!(err
            .to_string()
            .contains("request options require server mode"));
    }
}
