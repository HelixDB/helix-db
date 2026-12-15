//! Error types for Helix database operations

use crate::config::ConfigError;
use crate::encoding::error::EncodingError;
use crate::search::vector::{
    VectorConfigError, VectorDimensionMismatch, VectorDistanceMetric, VectorItemDecodeError,
    VectorValidationError,
};
use helix_ast::error_code;
/// Whether a unique-index error names a node or an edge.
pub use helix_planner::catalog::ElementKind;
use slatedb::ErrorKind;

/// Index family whose canonical lifecycle authority is unavailable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexFamily {
    /// Equality and range secondary indexes.
    Secondary,
    /// HNSW vector indexes.
    Vector,
    /// Tantivy text indexes.
    Text,
    /// All dynamic families when graph mutation maintenance cannot be proven.
    DynamicIndexes,
}

impl core::fmt::Display for IndexFamily {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str(match self {
            Self::Secondary => "secondary",
            Self::Vector => "vector",
            Self::Text => "text",
            Self::DynamicIndexes => "dynamic indexes",
        })
    }
}

/// Typed reason an index operation must fail closed during the V2 cutover.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexLifecycleUnavailableReason {
    /// Canonical V2 catalog and physical-generation authority is not installed.
    CanonicalStateUnavailable,
    /// A graph write cannot prove exact same-transaction family maintenance.
    MutationMaintenanceUnavailable,
}

/// Writer-owned storage work that must complete before a reader may open.
///
/// Keeping resumable migration states separate from [`HelixDbError::MigrationRequired`]
/// lets managed runtimes expose a control-only process without treating malformed
/// storage as promotable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriterMigrationRequirement {
    /// A writer must atomically advance the durable storage version.
    StorageVersion {
        /// Durable storage version observed by the reader.
        found: u16,
        /// Storage version the current writer will install.
        target: u16,
    },
    /// The current storage version is installed, but writer-owned schema work remains.
    IncompleteStorageSchema,
}

impl core::fmt::Display for WriterMigrationRequirement {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match *self {
            Self::StorageVersion { found, target } => {
                write!(
                    formatter,
                    "storage version {found} must be upgraded to {target}"
                )
            }
            Self::IncompleteStorageSchema => {
                formatter.write_str("storage schema migration is incomplete")
            }
        }
    }
}

/// Retained queued-operation resource whose admission limit would be exceeded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexBackpressureResource {
    /// Charged bytes of every retained operation, including deletions: each
    /// counts its encoded size plus
    /// [`crate::config::IndexOperationQueueTuning::OPERATION_OVERHEAD_BYTES`].
    RetainedBytes,
    /// Distinct entity/generation members with one or more outstanding operations.
    PendingMembers,
    /// Superseded physical results one search would have to skip.
    SuppressedSearchResults,
    /// Analysis charge of the committed but unpublished documents one strong
    /// text search would analyze in its partition: the conservative charge,
    /// text bytes plus a fixed overhead per token, that one text publication
    /// also charges, bounded by
    /// [`crate::config::IndexOperationQueueTuning::strong_text_search_max_analysis_bytes`].
    PendingTextAnalysisBytes,
    /// Retained bytes of the latest committed but unpublished operations one
    /// strong vector search would decode and score exactly, bounded by
    /// [`crate::config::IndexOperationQueueTuning::strong_vector_search_max_pending_bytes`].
    PendingVectorBytes,
}

impl core::fmt::Display for IndexBackpressureResource {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str(match self {
            Self::RetainedBytes => "retained_bytes",
            Self::PendingMembers => "pending_members",
            Self::SuppressedSearchResults => "suppressed_search_results",
            Self::PendingTextAnalysisBytes => "pending_text_analysis_bytes",
            Self::PendingVectorBytes => "pending_vector_bytes",
        })
    }
}

/// Per-transaction ceiling that one write's queued index work exceeds on its
/// own, so retrying it unchanged can never succeed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexOperationBatchResource {
    /// Encoded bytes of one queue key's operand, bounded by the
    /// write-ahead-log entry limit.
    OperandBytes,
    /// Charged bytes of every staged operation, bounded by the per-index
    /// retained-byte limit: each counts its encoded size plus
    /// [`crate::config::IndexOperationQueueTuning::OPERATION_OVERHEAD_BYTES`].
    RetainedBytes,
    /// Distinct entity/generation members staged, bounded by the per-index
    /// pending-member limit.
    PendingMembers,
    /// Analysis charge of the transaction's own unpublished documents that a
    /// text search in it would analyze in one partition, bounded by
    /// [`crate::config::IndexOperationQueueTuning::strong_text_search_max_analysis_bytes`].
    PendingTextAnalysisBytes,
}

impl core::fmt::Display for IndexOperationBatchResource {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str(match self {
            Self::OperandBytes => "operand_bytes",
            Self::RetainedBytes => "retained_bytes",
            Self::PendingMembers => "pending_members",
            Self::PendingTextAnalysisBytes => "pending_text_analysis_bytes",
        })
    }
}

/// Where a query read a parameter the request did not bind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParameterUse {
    /// A value, ID list, bound or expression input.
    Value,
    /// A count window size.
    CountWindow,
    /// The list a `foreach` iterates.
    ForEach,
}

impl core::fmt::Display for ParameterUse {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str(match self {
            Self::Value => "parameter",
            Self::CountWindow => "count window parameter",
            Self::ForEach => "foreach parameter",
        })
    }
}

/// Serialized resource whose Active text-mutation preflight exceeded policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActiveTextMutationResource {
    /// Distinct graph entities retained by one flush epoch.
    Entities,
    /// Conservative peak bytes retained by foreground text analysis.
    AnalysisBytes,
    /// Exact database key/value bytes read by the plan.
    InputBytes,
    /// Exact database writes staged by the graph transaction.
    OutputOperations,
    /// Exact database key/value bytes staged by the graph transaction.
    OutputBytes,
    /// Immutable text split payload bytes awaiting publication.
    SplitBytes,
    /// Aggregate immutable payload bytes retained across all destinations.
    RetainedSplitBytes,
    /// Encoded V2 manifest-page value bytes after the append.
    ManifestPageBytes,
    /// UTF-8 bytes of one document's substring-indexed text.
    SubstringDocumentBytes,
}

impl core::fmt::Display for ActiveTextMutationResource {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str(match self {
            Self::Entities => "entities",
            Self::AnalysisBytes => "analysis_bytes",
            Self::InputBytes => "input_bytes",
            Self::OutputOperations => "output_operations",
            Self::OutputBytes => "output_bytes",
            Self::SplitBytes => "split_bytes",
            Self::RetainedSplitBytes => "retained_split_bytes",
            Self::ManifestPageBytes => "manifest_page_bytes",
            Self::SubstringDocumentBytes => "substring_document_bytes",
        })
    }
}

impl core::fmt::Display for IndexLifecycleUnavailableReason {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str(match self {
            Self::CanonicalStateUnavailable => "canonical V2 state is not installed",
            Self::MutationMaintenanceUnavailable => {
                "same-transaction V2 mutation maintenance is not installed"
            }
        })
    }
}

/// Typed secondary-value failures shared by build and active maintenance.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SecondaryIndexValueError {
    /// Equality indexing does not define a canonical row for this value type.
    #[error("unsupported equality value type {value_type}")]
    UnsupportedEqualityValue {
        /// Stable property-value variant name.
        value_type: &'static str,
    },
    /// Range indexing does not define an ordered domain for this value type.
    #[error("unsupported range value type {value_type}")]
    UnsupportedRangeValue {
        /// Stable property-value variant name.
        value_type: &'static str,
    },
    /// Runtime range bounds belong to incomparable domains.
    #[error("range bounds are not comparable: {lower_type} and {upper_type}")]
    NonComparableDynamicBounds {
        /// Stable lower-bound variant name.
        lower_type: &'static str,
        /// Stable upper-bound variant name.
        upper_type: &'static str,
    },
    /// NaN has no ordered range-index position.
    #[error("NaN is not supported by range indexes")]
    NaNRangeValue,
    /// A complete canonical secondary key would exceed the format limit.
    #[error("encoded secondary key is too large: {encoded_len} bytes exceeds {maximum}")]
    EncodedKeyTooLarge {
        /// Observed encoded length.
        encoded_len: usize,
        /// Maximum accepted encoded length.
        maximum: usize,
    },
}

/// Operand whose runtime value failed its operator's type contract.
///
/// Each operand implies the type it requires, so an error cannot name a type
/// its operator does not demand.
///
/// ```
/// use db::error::EvaluationOperand;
/// assert_eq!(EvaluationOperand::ArithmeticLeft.to_string(), "left expression");
/// assert_eq!(EvaluationOperand::ArithmeticLeft.expected(), "numeric");
/// assert_eq!(EvaluationOperand::RemainderRight.expected(), "i64");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvaluationOperand {
    /// Left operand of `add`, `sub`, `mul` or `div`.
    ArithmeticLeft,
    /// Right operand of `add`, `sub`, `mul` or `div`.
    ArithmeticRight,
    /// Operand of `neg`.
    Negation,
    /// Dividend of `modulo`.
    RemainderLeft,
    /// Divisor of `modulo`.
    RemainderRight,
    /// Property value `sack_add` adds.
    SackProperty,
    /// Current sack value `sack_add` adds to.
    CurrentSack,
}

impl EvaluationOperand {
    /// The value type this operand requires.
    #[must_use]
    pub const fn expected(self) -> &'static str {
        match self {
            Self::RemainderLeft | Self::RemainderRight => "i64",
            Self::ArithmeticLeft
            | Self::ArithmeticRight
            | Self::Negation
            | Self::SackProperty
            | Self::CurrentSack => "numeric",
        }
    }
}

impl core::fmt::Display for EvaluationOperand {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str(match self {
            Self::ArithmeticLeft => "left expression",
            Self::ArithmeticRight => "right expression",
            Self::Negation => "neg expression",
            Self::RemainderLeft => "mod left expression",
            Self::RemainderRight => "mod right expression",
            Self::SackProperty => "sack_add property",
            Self::CurrentSack => "sack_add current sack",
        })
    }
}

/// Integer operation whose result can leave the signed 64-bit range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntegerOperation {
    /// `neg` of `i64::MIN`.
    Negation,
    /// `modulo` of `i64::MIN` by `-1`.
    Remainder,
    /// `sack_add` of two integers.
    SackAdd,
}

impl core::fmt::Display for IntegerOperation {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str(match self {
            Self::Negation => "neg expression",
            Self::Remainder => "mod expression",
            Self::SackAdd => "sack_add",
        })
    }
}

/// Operation that fails on a zero divisor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DivisionOperation {
    /// `div`, whose float result would be infinity or NaN.
    Division,
    /// `modulo`.
    Remainder,
}

impl core::fmt::Display for DivisionOperation {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        formatter.write_str(match self {
            Self::Division => "div expression",
            Self::Remainder => "mod expression",
        })
    }
}

/// Two-operand float operation: an operand must be finite, and finite operands
/// can still give a result past the `f64` range. A native response carries
/// floats as plain JSON numbers, which cannot hold infinity or NaN.
///
/// ```
/// use db::error::FloatOperation;
/// use helix_planner::ir::native::Arithmetic;
/// assert_eq!(FloatOperation::Arithmetic(Arithmetic::Multiply).to_string(), "mul expression");
/// assert_eq!(FloatOperation::SackAdd.to_string(), "sack_add");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FloatOperation {
    /// `add`, `sub`, `mul` or `div`.
    Arithmetic(helix_planner::ir::native::Arithmetic),
    /// `sack_add` widened to `f64`.
    SackAdd,
}

impl core::fmt::Display for FloatOperation {
    fn fmt(&self, formatter: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Arithmetic(operation) => write!(formatter, "{} expression", operation.name()),
            Self::SackAdd => formatter.write_str("sack_add"),
        }
    }
}

/// `aggregateBy` function that reads its values as numbers, so each must be
/// finite. `Count` only counts values, so it never fails on one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumericAggregate {
    /// `Sum`.
    Sum,
    /// `Mean`.
    Mean,
    /// `Min`.
    Min,
    /// `Max`.
    Max,
}

/// A row's runtime value failed an expression operator's contract.
///
/// The query is valid but cannot be evaluated for this data, so the request
/// fails as the caller's, before any commit: `type_error` for a wrong operand
/// type (a missing property reads as `Null`) and `arithmetic_error` for a
/// zero divisor, an `i64` overflow or a float that is not finite, the
/// categories Cypher reports for the same conditions.
///
/// ```
/// use db::error::{EvaluationError, EvaluationOperand, HelixDbError};
/// use helix_ast::error_code::QueryErrorCode;
/// let error = HelixDbError::from(EvaluationError::OperandType {
///     operand: EvaluationOperand::ArithmeticLeft,
///     found: "String",
/// });
/// assert_eq!(error.to_string(), "Query error: left expression must be numeric, got String");
/// assert_eq!(error.error_code(), QueryErrorCode::TypeError);
/// assert_eq!(error.error_code().failure_class().http_status(), 400);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EvaluationError {
    /// An operand's value has a type its operator does not accept.
    #[error("{operand} must be {}, got {found}", operand.expected())]
    OperandType {
        /// Operand that failed.
        operand: EvaluationOperand,
        /// Stable property-value variant name of the value it held.
        found: &'static str,
    },
    /// Integer arithmetic left the signed 64-bit range.
    #[error("{operation} overflows i64")]
    IntegerOverflow {
        /// Operation that overflowed.
        operation: IntegerOperation,
    },
    /// `div` or `modulo` by zero.
    #[error("{operation} has a zero divisor")]
    ZeroDivisor {
        /// Operation whose divisor is zero.
        operation: DivisionOperation,
    },
    /// A float operation read a stored infinity or NaN, even where the
    /// result would be finite, such as `1 / inf`.
    #[error("{operation} operand is not a finite number")]
    NonFiniteOperand {
        /// Operation whose operand is not finite.
        operation: FloatOperation,
    },
    /// `neg` read a stored infinity or NaN.
    #[error("neg expression operand is not a finite number")]
    NonFiniteNegation,
    /// Finite operands gave a float result past the `f64` range.
    #[error("{operation} result is not a finite number")]
    NonFiniteResult {
        /// Operation whose result is not finite.
        operation: FloatOperation,
    },
    /// `aggregateBy` read a stored infinity or NaN.
    #[error("aggregateBy {function:?} input is not a finite number")]
    NonFiniteAggregateInput {
        /// Aggregate function that read it.
        function: NumericAggregate,
    },
    /// `aggregateBy Sum` of finite values passed the `f64` range. A `Mean`
    /// lies between the smallest and largest value, so it never does.
    #[error("aggregateBy Sum result is not a finite number")]
    AggregateSumOverflow,
}

/// Errors that can occur in Helix database operations
#[derive(Debug, thiserror::Error)]
pub enum HelixDbError {
    /// Error from the underlying SlateDB storage
    #[error("Storage error: {0}")]
    Storage(#[source] slatedb::Error),

    /// Error encoding/decoding graph data
    #[error("Encoding error: {0}")]
    Encoding(#[from] EncodingError),

    /// Transaction conflict during commit
    #[error("Transaction conflict: {0}")]
    TransactionConflict(String),

    /// A standalone reader advanced while one request was executing.
    #[error("Request read view changed during execution; retry the request")]
    RequestReadViewChanged,

    /// A transport-owned monotonic query deadline elapsed.
    #[error("Query execution deadline exceeded")]
    QueryDeadlineExceeded,

    /// Retaining an interpreter buffer would exceed the request's memory budget.
    #[error("Query memory budget exceeded")]
    QueryMemoryLimitExceeded,

    /// Reader retirement cancelled an admitted read before completion.
    #[error("Query was cancelled because its reader is retiring")]
    QueryCancelledByReaderRetirement,

    /// Invalid node ID
    #[error("Invalid node ID: {0}")]
    InvalidNodeId(u64),

    /// Node not found
    #[error("Node not found: {0}")]
    NodeNotFound(u64),

    /// Edge not found
    #[error("Edge not found: {from} -> {to}")]
    EdgeNotFound {
        /// Source node ID
        from: u64,
        /// Target node ID
        to: u64,
    },

    /// Database is closed
    #[error("Database is closed")]
    DatabaseClosed,

    /// Configuration error
    #[error("Configuration error: {0}")]
    Config(String),

    /// Dynamic-index work is disabled until its canonical V2 contract exists.
    #[error("Index lifecycle unavailable for {family}: {reason}")]
    IndexLifecycleUnavailable {
        /// Family whose authority cannot be proven.
        family: IndexFamily,
        /// Missing contract that requires fail-closed behavior.
        reason: IndexLifecycleUnavailableReason,
    },

    /// Explicit secondary stepping is only valid under Disabled scheduling.
    #[error("Explicit secondary lifecycle stepping requires Disabled worker mode")]
    SecondaryLifecycleSteppingRequiresDisabledMode,

    /// Explicit migration stepping is only valid under Disabled scheduling.
    #[error("Explicit migration stepping requires Disabled worker mode")]
    MigrationSteppingRequiresDisabledMode,

    /// An indexed text document exceeds its per-document admission allowance.
    ///
    /// Writes report it before commit. The queue publisher also raises it
    /// internally when one publication exceeds its budget, and trims instead.
    #[error("Active text mutation exceeds {resource}: observed {observed}, limit {limit}. This is a hard per-document limit; shorten the indexed text.")]
    ActiveTextMutationLimitExceeded {
        /// Resource rejected before intent creation or object I/O.
        resource: ActiveTextMutationResource,
        /// Exact serialized or operation count measured by preflight.
        observed: u64,
        /// Positive configured ceiling.
        limit: u64,
    },

    /// Committed but unpublished vector/text work for one index is saturated.
    ///
    /// Either a write transaction was rejected before commit, or a strong
    /// search found more results superseded by committed but unpublished work
    /// ahead of its answer than it may skip, or a strong text search found
    /// more committed but unpublished text to analyze than its bound
    /// ([`crate::config::IndexOperationQueueTuning::strong_text_search_max_analysis_bytes`]),
    /// or a strong vector search found more committed but unpublished vector
    /// work to score than its bound
    /// ([`crate::config::IndexOperationQueueTuning::strong_vector_search_max_pending_bytes`]);
    /// a write's own changes alone never cause it. Eventual searches never
    /// fail this way. The whole request may be retried unchanged once the
    /// index worker publishes outstanding work. Work the worker holds back
    /// ([`crate::BlockedIndexEntity`], only after limits were lowered) is
    /// never published, so text it alone keeps past the bound fails strong
    /// text searches until a later write to it publishes or the bound is
    /// raised. A write that exceeds a limit on its own fails with
    /// [`Self::IndexOperationBatchTooLarge`] instead.
    #[error("index backpressure on {scope:?} index {index_id}: {resource} would reach {requested}, limit {limit}. Retry after outstanding index work is published.")]
    IndexBackpressure {
        /// Data scope owning the logical index.
        scope: crate::encoding::v2::keys::scope::DataScope,
        /// Logical index whose retained work would exceed its limit.
        index_id: u64,
        /// Saturated resource.
        resource: IndexBackpressureResource,
        /// Resource total the rejected transaction would have produced, or
        /// the amount a rejected search reached when it stopped.
        requested: u64,
        /// Configured ceiling.
        limit: u64,
    },

    /// A write would saturate the queued work of a blocked index build.
    ///
    /// A hidden build's generation publishes its queued work only once the
    /// build activates, so waiting cannot clear this: the write may succeed
    /// once the blocked build operation is retried or aborted. A repair of
    /// the entity its blocker names, as that entity's first queued write or
    /// as its removal from the index, is admitted beyond the limits instead.
    #[error("index build {operation_id} of {scope:?} index {index_id} is blocked: {resource} would reach {requested}, limit {limit}. Repair what the blocker names and retry the operation, or abort it.")]
    IndexBuildBlocked {
        /// Data scope owning the logical index.
        scope: crate::encoding::v2::keys::scope::DataScope,
        /// Logical index whose retained work would exceed its limit.
        index_id: u64,
        /// Canonical lowercase UUID of the blocked build operation.
        operation_id: String,
        /// Saturated resource.
        resource: IndexBackpressureResource,
        /// Resource total the rejected transaction would have produced.
        requested: u64,
        /// Configured ceiling.
        limit: u64,
    },

    /// One transaction staged more queued index work than any single
    /// transaction may carry: an operand too large to commit, more than a
    /// per-index backlog limit even with no outstanding work, or more text of
    /// its own than one of its text searches may analyze.
    #[error("queued index operations for index {index_id} in one transaction need {resource} {observed}, limit {limit}. This is a hard write-batch limit; split the write into smaller transactions.")]
    IndexOperationBatchTooLarge {
        /// Logical index whose ceiling the transaction exceeded.
        index_id: u64,
        /// Exceeded per-transaction ceiling.
        resource: IndexOperationBatchResource,
        /// Exact amount the transaction alone requires.
        observed: u64,
        /// Configured ceiling.
        limit: u64,
    },

    /// Present graph data cannot satisfy an index source contract.
    #[error("Invalid index source data: {reason}")]
    InvalidIndexSourceData {
        /// Stable human-readable source validation failure.
        reason: String,
    },

    /// A value could not satisfy the canonical V2 index model.
    #[error("Invalid V2 index model: {0}")]
    InvalidIndexV2Model(#[from] crate::index_lifecycle::IndexV2ModelError),

    /// A graph or query value cannot satisfy the secondary-index contract.
    #[error("Invalid secondary index value: {0}")]
    SecondaryIndexValue(#[from] SecondaryIndexValueError),

    /// Existing storage needs an explicit external migration before V2 opens.
    #[error("Migration required: {reason}")]
    MigrationRequired {
        /// Stable reason the runtime refused to initialize or interpret rows.
        reason: String,
    },

    /// Storage is valid and can be resumed only through the writer-open path.
    #[error("Writer migration required: {requirement}")]
    WriterMigrationRequired {
        /// Exact writer-owned work required before readers may open.
        requirement: WriterMigrationRequirement,
    },

    /// Storage was written by a newer index format than this binary supports.
    #[error("Unsupported index storage version {found}; this binary supports {supported}")]
    UnsupportedIndexStorageVersion {
        /// Durable format encountered at open.
        found: u16,
        /// Current format supported by this binary.
        supported: u16,
    },

    /// A bounded durable numeric namespace has no allocatable IDs remaining.
    #[error("Identifier exhausted: {0}")]
    IdentifierExhausted(&'static str),

    /// Bounded random-ID collision retries could not find an unused identity.
    #[error("Identifier allocation failed for {kind} after {attempts} attempts")]
    IdentifierAllocationFailed {
        /// Durable identity namespace being allocated.
        kind: &'static str,
        /// Checked maximum candidates considered.
        attempts: usize,
    },

    /// Canonical rows could not form one trustworthy scoped runtime catalog.
    #[error("V2 index catalog corruption: {0}")]
    IndexCatalogCorruption(String),

    /// A retained active handle no longer names the canonical active revision.
    #[error(
        "stale index generation: index {index_id}, generation {generation}, revision {record_revision}"
    )]
    StaleIndexGeneration {
        /// Logical index ID retained by the caller.
        index_id: u64,
        /// Physical generation retained by the caller.
        generation: u64,
        /// Canonical record revision retained by the caller.
        record_revision: u64,
    },

    /// A newer writer fenced this writer while the request's commit was in
    /// flight, so whether it committed is unknown.
    #[error("a newer writer fenced this writer, so the outcome of the commit is unknown")]
    WriterFencedCommitOutcomeUnknown,

    /// Invalid vector index configuration.
    #[error("Invalid vector configuration: {0}")]
    InvalidVectorConfig(#[from] VectorConfigError),

    /// Stored vector row bytes do not satisfy their validated index contract.
    #[error("Invalid vector item: {0}")]
    InvalidVectorItem(#[from] VectorItemDecodeError),

    /// Object store error
    #[error("Object store error: {0}")]
    ObjectStore(#[from] slatedb::object_store::Error),

    /// Query/traversal error
    #[error("Query error: {0}")]
    Query(String),

    /// A row's runtime value failed an expression operator's contract.
    #[error("Query error: {0}")]
    Evaluation(#[from] EvaluationError),

    /// The query read a parameter the request did not bind.
    #[error("Query error: {used_as} `{name}` is not bound")]
    UnboundParameter {
        /// How the query read the parameter.
        used_as: ParameterUse,
        /// Parameter name.
        name: String,
    },
    /// A grep pattern supplied at execution (a request parameter) is not a
    /// string, is malformed, or can match the empty string.
    #[error("Invalid grep pattern: {0}")]
    InvalidGrepPattern(String),

    /// Query planning failed before execution started.
    #[error("planner error: {0}")]
    Planner(#[from] helix_planner::error::PlannerError),

    /// Query JSON could not be decoded at the embedded boundary.
    #[error("Query error: invalid query JSON: {0}")]
    InvalidQueryJson(String),

    /// Operation requires a writer handle.
    #[error("writer mode required, current mode is {actual}")]
    WriterModeRequired {
        /// Current database mode.
        actual: &'static str,
    },

    /// Operation requires a standalone reader handle.
    #[error("reader mode required, current mode is {actual}")]
    ReaderModeRequired {
        /// Current database mode.
        actual: &'static str,
    },

    /// Vector index already exists
    #[error("Vector index already exists: {0}")]
    IndexAlreadyExists(String),

    /// A create request reused a logical index identity with different semantics.
    #[error("Index definition conflicts in fields: {differing_fields}")]
    IndexDefinitionConflict {
        /// Authoritative definition already owning the logical identity.
        existing: Box<crate::index_lifecycle::ValidatedDynamicIndexDefinition>,
        /// Validated definition requested by the caller.
        requested: Box<crate::index_lifecycle::ValidatedDynamicIndexDefinition>,
        /// Canonical, non-empty set of incompatible fields.
        differing_fields: crate::config::NonEmptyDefinitionDifferences,
    },

    /// The logical identity is already changing lifecycle state.
    #[error("Index is busy in lifecycle state {state}")]
    IndexBusy {
        /// Canonical state that prevents this request.
        state: &'static str,
    },

    /// No retained operation with this ID exists in the requested scope.
    #[error("Index operation not found: {operation_id}")]
    IndexOperationNotFound {
        /// Canonical lowercase UUID supplied by the caller.
        operation_id: String,
    },

    /// The retained operation cannot be converted into build-abort cleanup.
    #[error("Index operation {operation_id} is not abortable: {reason}")]
    IndexOperationNotAbortable {
        /// Canonical lowercase UUID supplied by the caller.
        operation_id: String,
        /// Stable diagnostic reason.
        reason: &'static str,
    },

    /// Requested logical or physical index does not exist.
    #[error("index_not_found: {0}")]
    IndexNotFound(String),

    /// A unique node or edge equality index already holds the value for
    /// another element of the label.
    ///
    /// ```
    /// use db::error::{ElementKind, HelixDbError};
    ///
    /// let error = HelixDbError::UniqueConstraintViolation {
    ///     element: ElementKind::Edge,
    ///     label: "PAID".to_string(),
    ///     property: "eventId".to_string(),
    ///     value: "<hashed secondary value>".to_string(),
    ///     existing_id: 5,
    ///     attempted_id: 7,
    /// };
    /// assert_eq!(
    ///     error.to_string(),
    ///     "Unique constraint violated for PAID.eventId on value <hashed secondary value>: \
    ///      existing edge 5, attempted edge 7"
    /// );
    /// ```
    #[error(
        "Unique constraint violated for {label}.{property} on value {value}: existing {element} {existing_id}, attempted {element} {attempted_id}"
    )]
    UniqueConstraintViolation {
        /// Whether the unique index covers nodes or edges.
        element: ElementKind,
        /// Label scope for the unique index.
        label: String,
        /// Indexed property name.
        property: String,
        /// Conflicting value.
        value: String,
        /// Existing node or edge already owning the value.
        existing_id: u64,
        /// Node or edge attempting to claim the value.
        attempted_id: u64,
    },

    /// A unique node or edge equality index cannot hold the value's type.
    #[error(
        "Unique {element} equality index {label}.{property} does not support value type {value_type} on {element} {entity_id}"
    )]
    UnsupportedUniqueIndexValueType {
        /// Whether the unique index covers nodes or edges.
        element: ElementKind,
        /// Label scope for the unique index.
        label: String,
        /// Indexed property name.
        property: String,
        /// Node or edge carrying the unsupported value.
        entity_id: u64,
        /// Unsupported property value type.
        value_type: String,
    },

    /// Invalid vector dimension
    #[error("Invalid vector dimension: expected {expected}, got {got}")]
    InvalidDimension {
        /// Expected dimension
        expected: usize,
        /// Actual dimension
        got: usize,
    },

    /// A vector component was NaN or infinite at a public boundary.
    #[error("Invalid vector component at index {index}: value must be finite")]
    InvalidVectorComponent {
        /// Zero-based component offset.
        index: usize,
    },

    /// A finite vector component exceeded its metric/dimension score-safe domain.
    #[error(
        "{metric:?} vector dimension {dimension} component {component_index} magnitude {observed_magnitude} exceeds inclusive maximum {inclusive_maximum}"
    )]
    VectorComponentMagnitudeExceeded {
        /// Bound distance metric.
        metric: VectorDistanceMetric,
        /// Authoritative component count.
        dimension: usize,
        /// Zero-based component offset.
        component_index: usize,
        /// Absolute observed component value.
        observed_magnitude: f32,
        /// Inclusive accepted maximum.
        inclusive_maximum: f32,
    },

    /// Cosine distance is undefined for a true zero vector.
    #[error("Invalid cosine vector: norm must be non-zero")]
    ZeroNormCosineVector,

    /// A legacy cosine payload cannot be materialized into authoritative graph state.
    #[error(
        "legacy cosine vector index {element_kind:?} {label}.{property} contains a zero-norm vector for entity {entity_id}"
    )]
    LegacyZeroNormCosineVector {
        /// Node or edge namespace containing the entity.
        element_kind: crate::index_lifecycle::IndexElementKind,
        /// Label component of the exact legacy definition.
        label: String,
        /// Property component of the exact legacy definition.
        property: String,
        /// Entity whose HNSW payload is incompatible with V2 cosine semantics.
        entity_id: u64,
    },

    /// Internal storage invariant violation.
    #[error("Storage invariant violated: {0}")]
    InvariantViolation(String),
}

impl From<ConfigError> for HelixDbError {
    fn from(value: ConfigError) -> Self {
        Self::Config(value.to_string())
    }
}

impl From<slatedb::Error> for HelixDbError {
    fn from(error: slatedb::Error) -> Self {
        if crate::transaction::is_admission_failure(&error) {
            Self::QueryMemoryLimitExceeded
        } else {
            Self::Storage(error)
        }
    }
}

impl HelixDbError {
    /// Stable machine-readable code for this database failure.
    pub fn error_code(&self) -> error_code::QueryErrorCode {
        match self {
            Self::Storage(error) if crate::transaction::is_admission_failure(error) => {
                error_code::QueryErrorCode::QueryMemoryLimitExceeded
            }
            Self::Storage(error) if error.kind() == ErrorKind::Transaction => {
                error_code::QueryErrorCode::TransactionConflict
            }
            // Fenced storage fails every later request, read or write, and a
            // write it was committing may have landed: one code for all.
            Self::Storage(error)
                if error.kind() == ErrorKind::Closed(slatedb::CloseReason::Fenced) =>
            {
                error_code::QueryErrorCode::WriterFencedCommitOutcomeUnknown
            }
            Self::Storage(_) | Self::ObjectStore(_) => error_code::QueryErrorCode::StorageError,
            // Only a label a caller chose is too long: a stored label frame
            // past the bound decodes as a malformed key.
            Self::Encoding(EncodingError::LabelTooLong { .. }) => {
                error_code::QueryErrorCode::InvalidQuery
            }
            Self::Encoding(_)
            | Self::InvalidVectorItem(_)
            | Self::IdentifierAllocationFailed { .. }
            | Self::IndexCatalogCorruption(_)
            | Self::LegacyZeroNormCosineVector { .. }
            | Self::InvariantViolation(_) => error_code::QueryErrorCode::InternalError,
            Self::TransactionConflict(_) => error_code::QueryErrorCode::TransactionConflict,
            Self::RequestReadViewChanged => error_code::QueryErrorCode::RequestReadViewChanged,
            Self::QueryDeadlineExceeded => error_code::QueryErrorCode::QueryDeadlineExceeded,
            Self::QueryMemoryLimitExceeded => error_code::QueryErrorCode::QueryMemoryLimitExceeded,
            Self::QueryCancelledByReaderRetirement => {
                error_code::QueryErrorCode::QueryCancelledByReaderRetirement
            }
            Self::InvalidNodeId(_) => error_code::QueryErrorCode::InvalidNodeId,
            Self::NodeNotFound(_) => error_code::QueryErrorCode::NodeNotFound,
            Self::EdgeNotFound { .. } => error_code::QueryErrorCode::EdgeNotFound,
            Self::DatabaseClosed => error_code::QueryErrorCode::DatabaseClosed,
            Self::Config(_) => error_code::QueryErrorCode::InvalidConfiguration,
            Self::IndexLifecycleUnavailable { .. } => {
                error_code::QueryErrorCode::IndexLifecycleUnavailable
            }
            Self::SecondaryLifecycleSteppingRequiresDisabledMode => {
                error_code::QueryErrorCode::SecondaryLifecycleSteppingRequiresDisabledMode
            }
            Self::MigrationSteppingRequiresDisabledMode => {
                error_code::QueryErrorCode::MigrationSteppingRequiresDisabledMode
            }
            Self::IndexBackpressure { .. } => error_code::QueryErrorCode::IndexBackpressure,
            Self::IndexBuildBlocked { .. } => error_code::QueryErrorCode::IndexBuildBlocked,
            Self::IndexOperationBatchTooLarge { .. } => {
                error_code::QueryErrorCode::IndexOperationBatchTooLarge
            }
            Self::ActiveTextMutationLimitExceeded { .. } => {
                error_code::QueryErrorCode::ActiveTextMutationLimitExceeded
            }
            Self::InvalidIndexSourceData { .. } => {
                error_code::QueryErrorCode::InvalidIndexSourceData
            }
            Self::InvalidIndexV2Model(
                crate::index_lifecycle::IndexV2ModelError::IdentifierExhausted {
                    kind: "index generation ID",
                },
            ) => error_code::QueryErrorCode::IndexGenerationExhausted,
            Self::InvalidIndexV2Model(
                crate::index_lifecycle::IndexV2ModelError::IdentifierExhausted {
                    kind: "index revision",
                },
            ) => error_code::QueryErrorCode::IndexRevisionExhausted,
            Self::InvalidIndexV2Model(
                crate::index_lifecycle::IndexV2ModelError::IdentifierExhausted {
                    kind: "index operation revision",
                },
            ) => error_code::QueryErrorCode::IndexOperationRevisionExhausted,
            Self::InvalidIndexV2Model(_) => error_code::QueryErrorCode::InvalidIndexModel,
            Self::SecondaryIndexValue(_) => error_code::QueryErrorCode::InvalidSecondaryIndexValue,
            Self::MigrationRequired { .. } => error_code::QueryErrorCode::MigrationRequired,
            Self::WriterMigrationRequired { .. } => {
                error_code::QueryErrorCode::WriterMigrationRequired
            }
            Self::UnsupportedIndexStorageVersion { .. } => {
                error_code::QueryErrorCode::UnsupportedIndexStorageVersion
            }
            Self::IdentifierExhausted("logical index ID") => {
                error_code::QueryErrorCode::IndexIdExhausted
            }
            Self::IdentifierExhausted("vector physical index ID") => {
                error_code::QueryErrorCode::VectorPhysicalIdExhausted
            }
            Self::IdentifierExhausted(_) => error_code::QueryErrorCode::IdentifierExhausted,
            Self::StaleIndexGeneration { .. } => error_code::QueryErrorCode::StaleIndexGeneration,
            Self::WriterFencedCommitOutcomeUnknown => {
                error_code::QueryErrorCode::WriterFencedCommitOutcomeUnknown
            }
            Self::InvalidVectorConfig(_) => error_code::QueryErrorCode::InvalidVectorConfiguration,
            Self::Query(_) => error_code::QueryErrorCode::InvalidQuery,
            Self::Evaluation(EvaluationError::OperandType { .. }) => {
                error_code::QueryErrorCode::TypeError
            }
            Self::Evaluation(
                EvaluationError::IntegerOverflow { .. }
                | EvaluationError::ZeroDivisor { .. }
                | EvaluationError::NonFiniteOperand { .. }
                | EvaluationError::NonFiniteNegation
                | EvaluationError::NonFiniteResult { .. }
                | EvaluationError::NonFiniteAggregateInput { .. }
                | EvaluationError::AggregateSumOverflow,
            ) => error_code::QueryErrorCode::ArithmeticError,
            Self::UnboundParameter { .. } => error_code::QueryErrorCode::UnboundParameter,
            Self::InvalidGrepPattern(_) => error_code::QueryErrorCode::InvalidGrepPattern,
            Self::Planner(error) => error.error_code(),
            Self::InvalidQueryJson(_) => error_code::QueryErrorCode::InvalidQueryJson,
            Self::WriterModeRequired { .. } => error_code::QueryErrorCode::WriterModeRequired,
            Self::ReaderModeRequired { .. } => error_code::QueryErrorCode::ReaderModeRequired,
            Self::IndexAlreadyExists(_) => error_code::QueryErrorCode::IndexAlreadyExists,
            Self::IndexDefinitionConflict { .. } => {
                error_code::QueryErrorCode::IndexDefinitionConflict
            }
            Self::IndexBusy { .. } => error_code::QueryErrorCode::IndexBusy,
            Self::IndexOperationNotFound { .. } => {
                error_code::QueryErrorCode::IndexOperationNotFound
            }
            Self::IndexOperationNotAbortable { .. } => {
                error_code::QueryErrorCode::IndexOperationNotAbortable
            }
            Self::IndexNotFound(_) => error_code::QueryErrorCode::IndexNotFound,
            Self::UniqueConstraintViolation { .. } => {
                error_code::QueryErrorCode::UniqueConstraintViolation
            }
            Self::UnsupportedUniqueIndexValueType { .. } => {
                error_code::QueryErrorCode::UnsupportedUniqueIndexValueType
            }
            Self::InvalidDimension { .. } => error_code::QueryErrorCode::InvalidVectorDimension,
            Self::InvalidVectorComponent { .. } => {
                error_code::QueryErrorCode::InvalidVectorComponent
            }
            Self::VectorComponentMagnitudeExceeded { .. } => {
                error_code::QueryErrorCode::VectorComponentMagnitudeExceeded
            }
            Self::ZeroNormCosineVector => error_code::QueryErrorCode::ZeroNormCosineVector,
        }
    }

    /// Stable public compatibility code when this error belongs to the index
    /// lifecycle API.
    pub fn index_error_code(&self) -> Option<&'static str> {
        let code = self.error_code();
        matches!(
            code,
            error_code::QueryErrorCode::IndexLifecycleUnavailable
                | error_code::QueryErrorCode::SecondaryLifecycleSteppingRequiresDisabledMode
                | error_code::QueryErrorCode::ActiveTextMutationLimitExceeded
                | error_code::QueryErrorCode::IndexBackpressure
                | error_code::QueryErrorCode::IndexBuildBlocked
                | error_code::QueryErrorCode::IndexOperationBatchTooLarge
                | error_code::QueryErrorCode::InvalidIndexSourceData
                | error_code::QueryErrorCode::IndexAlreadyExists
                | error_code::QueryErrorCode::IndexDefinitionConflict
                | error_code::QueryErrorCode::IndexBusy
                | error_code::QueryErrorCode::IndexNotFound
                | error_code::QueryErrorCode::IndexOperationNotFound
                | error_code::QueryErrorCode::IndexOperationNotAbortable
                | error_code::QueryErrorCode::IndexIdExhausted
                | error_code::QueryErrorCode::VectorPhysicalIdExhausted
                | error_code::QueryErrorCode::IndexGenerationExhausted
                | error_code::QueryErrorCode::IndexRevisionExhausted
                | error_code::QueryErrorCode::IndexOperationRevisionExhausted
                | error_code::QueryErrorCode::StaleIndexGeneration
        )
        .then_some(code.as_str())
    }

    /// Classifies a failure returned by an invoked durable storage commit.
    ///
    /// Once SlateDB reports that the committing writer was fenced, neither a
    /// retryable conflict nor a definite abort can be proven. Callers must
    /// therefore preserve the request as a terminal unknown outcome.
    pub fn from_storage_commit(error: slatedb::Error) -> Self {
        if error.kind() == ErrorKind::Closed(slatedb::CloseReason::Fenced) {
            Self::WriterFencedCommitOutcomeUnknown
        } else {
            Self::Storage(error)
        }
    }

    /// Returns true when asynchronous index work rejected the whole request
    /// (a write before commit, or a strong search) and an unchanged retry may
    /// later succeed.
    #[must_use]
    pub fn is_index_backpressure(&self) -> bool {
        self.error_code() == error_code::QueryErrorCode::IndexBackpressure
    }

    /// Returns true when the error represents a retryable transaction conflict.
    #[must_use]
    pub fn is_transaction_conflict(&self) -> bool {
        matches!(self, Self::TransactionConflict(_))
            || matches!(self, Self::Storage(storage_err) if storage_err.kind() == ErrorKind::Transaction)
    }

    /// Returns true when a public vector failed caller-controlled validation.
    ///
    /// Invalid persisted vector rows use [`Self::InvalidVectorItem`] or a
    /// legacy-specific error and deliberately remain internal failures.
    #[must_use]
    pub fn is_invalid_vector_input(&self) -> bool {
        matches!(
            self,
            Self::InvalidDimension { .. }
                | Self::InvalidVectorComponent { .. }
                | Self::VectorComponentMagnitudeExceeded { .. }
                | Self::ZeroNormCosineVector
        )
    }
}

impl From<VectorValidationError> for HelixDbError {
    fn from(error: VectorValidationError) -> Self {
        match error {
            VectorValidationError::DimensionMismatch(VectorDimensionMismatch {
                expected,
                actual,
            }) => Self::InvalidDimension {
                expected,
                got: actual,
            },
            VectorValidationError::NonFiniteComponent { index } => {
                Self::InvalidVectorComponent { index }
            }
            VectorValidationError::ZeroNormCosineVector => Self::ZeroNormCosineVector,
            VectorValidationError::ComponentMagnitudeExceeded {
                metric,
                dimension,
                component_index,
                observed_magnitude,
                inclusive_maximum,
            } => Self::VectorComponentMagnitudeExceeded {
                metric,
                dimension,
                component_index,
                observed_magnitude,
                inclusive_maximum,
            },
            VectorValidationError::MagnitudeDomain(error) => {
                Self::InvariantViolation(error.to_string())
            }
        }
    }
}

/// Result type alias for Helix operations
pub type Result<T> = std::result::Result<T, HelixDbError>;

#[cfg(test)]
mod tests {
    use super::*;
    use helix_ast::error_code::QueryErrorCode as Code;
    use helix_planner::catalog::{ElementKind, SearchIndexKind};
    use helix_planner::error::PlannerError;
    use helix_planner::ir::native::Arithmetic;
    use helix_planner::ir::NonEmptyString;

    fn missing_text_index() -> PlannerError {
        PlannerError::MissingSearchIndex {
            element: ElementKind::Node,
            kind: SearchIndexKind::Text,
            label: NonEmptyString::new("Document").expect("label is non-empty"),
            property: NonEmptyString::new("body").expect("property is non-empty"),
        }
    }

    #[test]
    fn config_errors_convert_to_database_errors_with_display_context() {
        let error = HelixDbError::from(ConfigError::new("bad config"));
        assert_eq!(error.to_string(), "Configuration error: bad config");
    }

    #[test]
    fn retryable_conflict_classification_is_explicit() {
        assert!(HelixDbError::TransactionConflict("retry".to_string()).is_transaction_conflict());
        assert!(!HelixDbError::WriterFencedCommitOutcomeUnknown.is_transaction_conflict());
        assert!(
            HelixDbError::Storage(slatedb::Error::transaction("retry".to_string()))
                .is_transaction_conflict()
        );
        assert!(
            !HelixDbError::Storage(slatedb::Error::invalid("not retryable".to_string()))
                .is_transaction_conflict()
        );
        assert!(!HelixDbError::Query("not retryable".to_string()).is_transaction_conflict());
    }

    #[test]
    fn invalid_request_classification_does_not_hide_internal_or_ambiguous_failures() {
        for error in [
            HelixDbError::WriterFencedCommitOutcomeUnknown,
            HelixDbError::InvariantViolation("corrupt row".to_string()),
            HelixDbError::Storage(slatedb::Error::invalid("storage failure".to_string())),
            HelixDbError::InvalidVectorItem(VectorItemDecodeError::HeaderMismatch),
            HelixDbError::Query("execution failure".to_string()),
            HelixDbError::IndexBusy { state: "building" },
        ] {
            assert_ne!(
                error.error_code().failure_class(),
                error_code::QueryFailureClass::InvalidRequest,
                "{error}"
            );
        }
    }

    #[test]
    fn invalid_vector_input_classification_excludes_physical_corruption() {
        let invalid_inputs = [
            HelixDbError::InvalidDimension {
                expected: 3,
                got: 2,
            },
            HelixDbError::InvalidVectorComponent { index: 1 },
            HelixDbError::VectorComponentMagnitudeExceeded {
                metric: VectorDistanceMetric::Euclidean,
                dimension: 3,
                component_index: 1,
                observed_magnitude: 4.0,
                inclusive_maximum: 3.0,
            },
            HelixDbError::ZeroNormCosineVector,
        ];
        assert!(invalid_inputs
            .iter()
            .all(HelixDbError::is_invalid_vector_input));
        assert!(invalid_inputs
            .iter()
            .all(|error| error.error_code().failure_class()
                == error_code::QueryFailureClass::InvalidRequest));

        assert!(
            !HelixDbError::InvalidVectorItem(VectorItemDecodeError::HeaderMismatch)
                .is_invalid_vector_input()
        );
        assert!(!HelixDbError::LegacyZeroNormCosineVector {
            element_kind: crate::index_lifecycle::IndexElementKind::Node,
            label: "Document".to_string(),
            property: "embedding".to_string(),
            entity_id: 7,
        }
        .is_invalid_vector_input());
        assert!(
            !HelixDbError::InvariantViolation("stored row is corrupt".to_string())
                .is_invalid_vector_input()
        );
    }

    #[test]
    fn database_error_variants_have_stable_semantic_codes() {
        let cases = vec![
            (
                HelixDbError::Storage(slatedb::Error::invalid("storage".to_string())),
                Code::StorageError,
            ),
            (
                HelixDbError::Storage(slatedb::Error::transaction("retry".to_string())),
                Code::TransactionConflict,
            ),
            (
                HelixDbError::ObjectStore(slatedb::object_store::Error::Generic {
                    store: "test",
                    source: Box::new(std::io::Error::other("object store")),
                }),
                Code::StorageError,
            ),
            (
                HelixDbError::Encoding(EncodingError::Custom("encoding".to_string())),
                Code::InternalError,
            ),
            (
                HelixDbError::Encoding(EncodingError::LabelTooLong {
                    len: 70_000,
                    maximum: 65_000,
                }),
                Code::InvalidQuery,
            ),
            (
                HelixDbError::TransactionConflict("retry".to_string()),
                Code::TransactionConflict,
            ),
            (
                HelixDbError::RequestReadViewChanged,
                Code::RequestReadViewChanged,
            ),
            (
                HelixDbError::QueryDeadlineExceeded,
                Code::QueryDeadlineExceeded,
            ),
            (
                HelixDbError::QueryMemoryLimitExceeded,
                Code::QueryMemoryLimitExceeded,
            ),
            (
                HelixDbError::QueryCancelledByReaderRetirement,
                Code::QueryCancelledByReaderRetirement,
            ),
            (
                HelixDbError::InvalidGrepPattern("unclosed group".to_string()),
                Code::InvalidGrepPattern,
            ),
            (HelixDbError::InvalidNodeId(0), Code::InvalidNodeId),
            (HelixDbError::NodeNotFound(1), Code::NodeNotFound),
            (
                HelixDbError::EdgeNotFound { from: 1, to: 2 },
                Code::EdgeNotFound,
            ),
            (HelixDbError::DatabaseClosed, Code::DatabaseClosed),
            (
                HelixDbError::UnboundParameter {
                    used_as: ParameterUse::ForEach,
                    name: "events".to_string(),
                },
                Code::UnboundParameter,
            ),
            (
                HelixDbError::Config("invalid".to_string()),
                Code::InvalidConfiguration,
            ),
            (
                HelixDbError::IndexLifecycleUnavailable {
                    family: IndexFamily::Vector,
                    reason: IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
                },
                Code::IndexLifecycleUnavailable,
            ),
            (
                HelixDbError::SecondaryLifecycleSteppingRequiresDisabledMode,
                Code::SecondaryLifecycleSteppingRequiresDisabledMode,
            ),
            (
                HelixDbError::MigrationSteppingRequiresDisabledMode,
                Code::MigrationSteppingRequiresDisabledMode,
            ),
            (
                HelixDbError::ActiveTextMutationLimitExceeded {
                    resource: ActiveTextMutationResource::Entities,
                    observed: 2,
                    limit: 1,
                },
                Code::ActiveTextMutationLimitExceeded,
            ),
            (
                HelixDbError::InvalidIndexSourceData {
                    reason: "invalid".to_string(),
                },
                Code::InvalidIndexSourceData,
            ),
            (
                HelixDbError::InvalidIndexV2Model(
                    crate::index_lifecycle::IndexV2ModelError::EmptyComponent { kind: "label" },
                ),
                Code::InvalidIndexModel,
            ),
            (
                HelixDbError::SecondaryIndexValue(SecondaryIndexValueError::NaNRangeValue),
                Code::InvalidSecondaryIndexValue,
            ),
            (
                HelixDbError::MigrationRequired {
                    reason: "legacy".to_string(),
                },
                Code::MigrationRequired,
            ),
            (
                HelixDbError::WriterMigrationRequired {
                    requirement: WriterMigrationRequirement::IncompleteStorageSchema,
                },
                Code::WriterMigrationRequired,
            ),
            (
                HelixDbError::UnsupportedIndexStorageVersion {
                    found: 3,
                    supported: 2,
                },
                Code::UnsupportedIndexStorageVersion,
            ),
            (
                HelixDbError::IdentifierExhausted("other"),
                Code::IdentifierExhausted,
            ),
            (
                HelixDbError::IdentifierExhausted("logical index ID"),
                Code::IndexIdExhausted,
            ),
            (
                HelixDbError::IdentifierExhausted("vector physical index ID"),
                Code::VectorPhysicalIdExhausted,
            ),
            (
                HelixDbError::IdentifierAllocationFailed {
                    kind: "operation",
                    attempts: 1,
                },
                Code::InternalError,
            ),
            (
                HelixDbError::IndexCatalogCorruption("corrupt".to_string()),
                Code::InternalError,
            ),
            (
                HelixDbError::StaleIndexGeneration {
                    index_id: 1,
                    generation: 2,
                    record_revision: 3,
                },
                Code::StaleIndexGeneration,
            ),
            (
                HelixDbError::WriterFencedCommitOutcomeUnknown,
                Code::WriterFencedCommitOutcomeUnknown,
            ),
            (
                HelixDbError::InvalidVectorConfig(VectorConfigError::EmptyIndexName),
                Code::InvalidVectorConfiguration,
            ),
            (
                HelixDbError::InvalidVectorItem(VectorItemDecodeError::HeaderMismatch),
                Code::InternalError,
            ),
            (
                HelixDbError::Query("invalid".to_string()),
                Code::InvalidQuery,
            ),
            (
                HelixDbError::InvalidQueryJson("invalid".to_string()),
                Code::InvalidQueryJson,
            ),
            (
                HelixDbError::WriterModeRequired { actual: "reader" },
                Code::WriterModeRequired,
            ),
            (
                HelixDbError::ReaderModeRequired { actual: "writer" },
                Code::ReaderModeRequired,
            ),
            (
                HelixDbError::IndexAlreadyExists("index".to_string()),
                Code::IndexAlreadyExists,
            ),
            (
                HelixDbError::IndexBusy { state: "building" },
                Code::IndexBusy,
            ),
            (
                HelixDbError::IndexOperationNotFound {
                    operation_id: "operation".to_string(),
                },
                Code::IndexOperationNotFound,
            ),
            (
                HelixDbError::IndexOperationNotAbortable {
                    operation_id: "operation".to_string(),
                    reason: "complete",
                },
                Code::IndexOperationNotAbortable,
            ),
            (
                HelixDbError::IndexNotFound("index".to_string()),
                Code::IndexNotFound,
            ),
            (
                HelixDbError::Planner(PlannerError::UnsupportedEdgeAllTarget),
                Code::UnsupportedEdgeAllTarget,
            ),
            (
                HelixDbError::Planner(missing_text_index()),
                Code::IndexNotFound,
            ),
            (
                HelixDbError::UniqueConstraintViolation {
                    element: ElementKind::Node,
                    label: "User".to_string(),
                    property: "email".to_string(),
                    value: "value".to_string(),
                    existing_id: 1,
                    attempted_id: 2,
                },
                Code::UniqueConstraintViolation,
            ),
            (
                HelixDbError::UniqueConstraintViolation {
                    element: ElementKind::Edge,
                    label: "PAID".to_string(),
                    property: "eventId".to_string(),
                    value: "value".to_string(),
                    existing_id: 1,
                    attempted_id: 2,
                },
                Code::UniqueConstraintViolation,
            ),
            (
                HelixDbError::UnsupportedUniqueIndexValueType {
                    element: ElementKind::Node,
                    label: "User".to_string(),
                    property: "email".to_string(),
                    entity_id: 1,
                    value_type: "array".to_string(),
                },
                Code::UnsupportedUniqueIndexValueType,
            ),
            (
                HelixDbError::UnsupportedUniqueIndexValueType {
                    element: ElementKind::Edge,
                    label: "PAID".to_string(),
                    property: "eventId".to_string(),
                    entity_id: 1,
                    value_type: "array".to_string(),
                },
                Code::UnsupportedUniqueIndexValueType,
            ),
            (
                HelixDbError::InvalidDimension {
                    expected: 3,
                    got: 2,
                },
                Code::InvalidVectorDimension,
            ),
            (
                HelixDbError::InvalidVectorComponent { index: 0 },
                Code::InvalidVectorComponent,
            ),
            (
                HelixDbError::VectorComponentMagnitudeExceeded {
                    metric: VectorDistanceMetric::Euclidean,
                    dimension: 1,
                    component_index: 0,
                    observed_magnitude: 2.0,
                    inclusive_maximum: 1.0,
                },
                Code::VectorComponentMagnitudeExceeded,
            ),
            (
                HelixDbError::ZeroNormCosineVector,
                Code::ZeroNormCosineVector,
            ),
            (
                HelixDbError::LegacyZeroNormCosineVector {
                    element_kind: crate::index_lifecycle::IndexElementKind::Node,
                    label: "Document".to_string(),
                    property: "embedding".to_string(),
                    entity_id: 1,
                },
                Code::InternalError,
            ),
            (
                HelixDbError::InvariantViolation("invariant".to_string()),
                Code::InternalError,
            ),
        ];

        for (error, expected) in cases {
            assert_eq!(error.error_code(), expected, "{error}");
        }
    }

    /// Every runtime evaluation failure is the caller's: `type_error` or
    /// `arithmetic_error`, HTTP 400, committed nothing, never retryable as is.
    #[test]
    fn every_evaluation_failure_is_a_typed_client_error() {
        let operands = [
            EvaluationOperand::ArithmeticLeft,
            EvaluationOperand::ArithmeticRight,
            EvaluationOperand::Negation,
            EvaluationOperand::RemainderLeft,
            EvaluationOperand::RemainderRight,
            EvaluationOperand::SackProperty,
            EvaluationOperand::CurrentSack,
        ];
        let operations = [
            IntegerOperation::Negation,
            IntegerOperation::Remainder,
            IntegerOperation::SackAdd,
        ];
        let divisions = [DivisionOperation::Division, DivisionOperation::Remainder];
        let float_operations = [
            FloatOperation::Arithmetic(Arithmetic::Add),
            FloatOperation::Arithmetic(Arithmetic::Subtract),
            FloatOperation::Arithmetic(Arithmetic::Multiply),
            FloatOperation::Arithmetic(Arithmetic::Divide),
            FloatOperation::SackAdd,
        ];
        let aggregates = [
            NumericAggregate::Sum,
            NumericAggregate::Mean,
            NumericAggregate::Min,
            NumericAggregate::Max,
        ];
        let expected = operands.len()
            + operations.len()
            + divisions.len()
            + 2 * float_operations.len()
            + 1
            + aggregates.len()
            + 1;
        let errors = operands
            .into_iter()
            .map(|operand| EvaluationError::OperandType {
                operand,
                found: "String",
            })
            .chain(
                operations
                    .into_iter()
                    .map(|operation| EvaluationError::IntegerOverflow { operation }),
            )
            .chain(
                divisions
                    .into_iter()
                    .map(|operation| EvaluationError::ZeroDivisor { operation }),
            )
            .chain(float_operations.into_iter().flat_map(|operation| {
                [
                    EvaluationError::NonFiniteOperand { operation },
                    EvaluationError::NonFiniteResult { operation },
                ]
            }))
            .chain([EvaluationError::NonFiniteNegation])
            .chain(
                aggregates
                    .into_iter()
                    .map(|function| EvaluationError::NonFiniteAggregateInput { function }),
            )
            .chain([EvaluationError::AggregateSumOverflow]);
        let float_name = |operation| match operation {
            FloatOperation::Arithmetic(Arithmetic::Add) => "add expression",
            FloatOperation::Arithmetic(Arithmetic::Subtract) => "sub expression",
            FloatOperation::Arithmetic(Arithmetic::Multiply) => "mul expression",
            FloatOperation::Arithmetic(Arithmetic::Divide) => "div expression",
            FloatOperation::SackAdd => "sack_add",
        };
        let mut messages = std::collections::BTreeSet::new();
        for error in errors {
            // This match stops compiling until a new variant, operand or
            // operation is classified; it is exercised only once listed above.
            let (code, message) = match error {
                EvaluationError::OperandType { operand, found } => {
                    let (name, expected) = match operand {
                        EvaluationOperand::ArithmeticLeft => ("left expression", "numeric"),
                        EvaluationOperand::ArithmeticRight => ("right expression", "numeric"),
                        EvaluationOperand::Negation => ("neg expression", "numeric"),
                        EvaluationOperand::RemainderLeft => ("mod left expression", "i64"),
                        EvaluationOperand::RemainderRight => ("mod right expression", "i64"),
                        EvaluationOperand::SackProperty => ("sack_add property", "numeric"),
                        EvaluationOperand::CurrentSack => ("sack_add current sack", "numeric"),
                    };
                    (
                        Code::TypeError,
                        format!("{name} must be {expected}, got {found}"),
                    )
                }
                EvaluationError::IntegerOverflow { operation } => (
                    Code::ArithmeticError,
                    format!(
                        "{} overflows i64",
                        match operation {
                            IntegerOperation::Negation => "neg expression",
                            IntegerOperation::Remainder => "mod expression",
                            IntegerOperation::SackAdd => "sack_add",
                        }
                    ),
                ),
                EvaluationError::ZeroDivisor { operation } => (
                    Code::ArithmeticError,
                    format!(
                        "{} has a zero divisor",
                        match operation {
                            DivisionOperation::Division => "div expression",
                            DivisionOperation::Remainder => "mod expression",
                        }
                    ),
                ),
                EvaluationError::NonFiniteOperand { operation } => (
                    Code::ArithmeticError,
                    format!("{} operand is not a finite number", float_name(operation)),
                ),
                EvaluationError::NonFiniteResult { operation } => (
                    Code::ArithmeticError,
                    format!("{} result is not a finite number", float_name(operation)),
                ),
                EvaluationError::NonFiniteNegation => (
                    Code::ArithmeticError,
                    "neg expression operand is not a finite number".to_string(),
                ),
                EvaluationError::NonFiniteAggregateInput { function } => (
                    Code::ArithmeticError,
                    format!(
                        "aggregateBy {} input is not a finite number",
                        match function {
                            NumericAggregate::Sum => "Sum",
                            NumericAggregate::Mean => "Mean",
                            NumericAggregate::Min => "Min",
                            NumericAggregate::Max => "Max",
                        }
                    ),
                ),
                EvaluationError::AggregateSumOverflow => (
                    Code::ArithmeticError,
                    "aggregateBy Sum result is not a finite number".to_string(),
                ),
            };
            let error = HelixDbError::from(error);
            assert_eq!(error.to_string(), format!("Query error: {message}"));
            assert!(messages.insert(message), "{error}");
            assert_eq!(error.error_code(), code, "{error}");
            let class = code.failure_class();
            assert_eq!(class, error_code::QueryFailureClass::InvalidRequest);
            assert_eq!(class.http_status(), 400);
            assert_eq!(class.grpc_code(), 3);
            assert_eq!(class.retryable(), None);
            assert!(class.rejects_before_commit());
            assert_eq!(error.index_error_code(), None);
            assert!(!error.is_transaction_conflict());
        }
        assert_eq!(messages.len(), expected);
    }

    /// Internal failures beside evaluation keep their 5xx class: a typed
    /// evaluation error never absorbs storage, corruption or invariant
    /// failures.
    #[test]
    fn internal_failures_stay_server_errors() {
        for error in [
            HelixDbError::Storage(slatedb::Error::invalid("storage failure".to_string())),
            HelixDbError::InvariantViolation("native predicate resolved to a non-boolean".into()),
            HelixDbError::IndexCatalogCorruption("corrupt".to_string()),
            HelixDbError::InvalidVectorItem(VectorItemDecodeError::HeaderMismatch),
            HelixDbError::Encoding(EncodingError::Custom("corrupt row".to_string())),
            HelixDbError::Query("union row branches produced mixed current element types".into()),
        ] {
            assert_eq!(
                error.error_code().failure_class().http_status(),
                500,
                "{error}"
            );
        }
    }

    #[test]
    fn planner_failures_keep_planner_codes_and_message() {
        let unsupported = HelixDbError::Planner(PlannerError::UnsupportedEdgeAllTarget);
        assert_eq!(unsupported.index_error_code(), None);
        assert_eq!(
            unsupported.error_code().failure_class(),
            error_code::QueryFailureClass::Planning
        );
        assert_eq!(
            unsupported.to_string(),
            format!("planner error: {}", PlannerError::UnsupportedEdgeAllTarget)
        );

        let missing_index = HelixDbError::from(missing_text_index());
        assert_eq!(missing_index.index_error_code(), Some("index_not_found"));
        assert_eq!(
            missing_index.error_code().failure_class(),
            error_code::QueryFailureClass::NotFound
        );
        assert!(!missing_index.is_transaction_conflict());
    }

    #[test]
    fn rich_error_variants_render_contract_fields() {
        for (used_as, rendered) in [
            (
                ParameterUse::Value,
                "Query error: parameter `ids` is not bound",
            ),
            (
                ParameterUse::CountWindow,
                "Query error: count window parameter `ids` is not bound",
            ),
            (
                ParameterUse::ForEach,
                "Query error: foreach parameter `ids` is not bound",
            ),
        ] {
            let error = HelixDbError::UnboundParameter {
                used_as,
                name: "ids".to_string(),
            };
            assert_eq!(error.to_string(), rendered);
            assert_eq!(
                error.error_code().failure_class(),
                error_code::QueryFailureClass::InvalidRequest
            );
        }
        assert_eq!(
            HelixDbError::UniqueConstraintViolation {
                element: ElementKind::Node,
                label: "User".to_string(),
                property: "email".to_string(),
                value: "\"a@example.com\"".to_string(),
                existing_id: 1,
                attempted_id: 2,
            }
            .to_string(),
            "Unique constraint violated for User.email on value \"a@example.com\": existing node 1, attempted node 2"
        );
        assert_eq!(
            HelixDbError::UniqueConstraintViolation {
                element: ElementKind::Edge,
                label: "PAID".to_string(),
                property: "eventId".to_string(),
                value: "\"evt-1\"".to_string(),
                existing_id: 5,
                attempted_id: 7,
            }
            .to_string(),
            "Unique constraint violated for PAID.eventId on value \"evt-1\": existing edge 5, attempted edge 7"
        );
        assert_eq!(
            HelixDbError::UnsupportedUniqueIndexValueType {
                element: ElementKind::Node,
                label: "User".to_string(),
                property: "email".to_string(),
                entity_id: 3,
                value_type: "F64".to_string(),
            }
            .to_string(),
            "Unique node equality index User.email does not support value type F64 on node 3"
        );
        assert_eq!(
            HelixDbError::UnsupportedUniqueIndexValueType {
                element: ElementKind::Edge,
                label: "PAID".to_string(),
                property: "eventId".to_string(),
                entity_id: 9,
                value_type: "F64".to_string(),
            }
            .to_string(),
            "Unique edge equality index PAID.eventId does not support value type F64 on edge 9"
        );
        assert_eq!(
            HelixDbError::InvalidDimension {
                expected: 3,
                got: 2,
            }
            .to_string(),
            "Invalid vector dimension: expected 3, got 2"
        );
        assert_eq!(
            HelixDbError::IndexLifecycleUnavailable {
                family: IndexFamily::Vector,
                reason: IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
            }
            .to_string(),
            "Index lifecycle unavailable for vector: canonical V2 state is not installed"
        );
        assert_eq!(
            HelixDbError::WriterMigrationRequired {
                requirement: WriterMigrationRequirement::StorageVersion {
                    found: 2,
                    target: 3,
                },
            }
            .to_string(),
            "Writer migration required: storage version 2 must be upgraded to 3"
        );
        assert_eq!(
            HelixDbError::WriterMigrationRequired {
                requirement: WriterMigrationRequirement::IncompleteStorageSchema,
            }
            .to_string(),
            "Writer migration required: storage schema migration is incomplete"
        );
    }

    #[test]
    fn lifecycle_errors_expose_frozen_machine_codes() {
        assert_eq!(
            HelixDbError::IndexBusy { state: "building" }.index_error_code(),
            Some("index_busy")
        );
        assert_eq!(
            HelixDbError::IndexOperationNotFound {
                operation_id: "018f0c58-6bc7-7c56-8d3d-9c5f18a0f001".to_string(),
            }
            .index_error_code(),
            Some("index_operation_not_found")
        );
        assert_eq!(
            HelixDbError::InvalidIndexV2Model(
                crate::index_lifecycle::IndexV2ModelError::IdentifierExhausted {
                    kind: "index operation revision",
                },
            )
            .index_error_code(),
            Some("index_operation_revision_exhausted")
        );
        assert_eq!(HelixDbError::NodeNotFound(1).index_error_code(), None);
        assert_eq!(
            HelixDbError::WriterFencedCommitOutcomeUnknown.index_error_code(),
            None
        );
    }

    #[test]
    fn active_text_limit_resources_render_stable_fields_and_machine_code() {
        let resources = [
            (ActiveTextMutationResource::Entities, "entities"),
            (ActiveTextMutationResource::AnalysisBytes, "analysis_bytes"),
            (ActiveTextMutationResource::InputBytes, "input_bytes"),
            (
                ActiveTextMutationResource::OutputOperations,
                "output_operations",
            ),
            (ActiveTextMutationResource::OutputBytes, "output_bytes"),
            (ActiveTextMutationResource::SplitBytes, "split_bytes"),
            (
                ActiveTextMutationResource::RetainedSplitBytes,
                "retained_split_bytes",
            ),
            (
                ActiveTextMutationResource::ManifestPageBytes,
                "manifest_page_bytes",
            ),
        ];
        for (resource, expected) in resources {
            assert_eq!(resource.to_string(), expected);
            let error = HelixDbError::ActiveTextMutationLimitExceeded {
                resource,
                observed: 513,
                limit: 512,
            };
            assert_eq!(
                error.error_code().failure_class(),
                error_code::QueryFailureClass::InvalidRequest
            );
            assert!(!error.is_transaction_conflict());
            assert_eq!(error.error_code(), Code::ActiveTextMutationLimitExceeded);
        }

        let error = HelixDbError::ActiveTextMutationLimitExceeded {
            resource: ActiveTextMutationResource::OutputBytes,
            observed: 11,
            limit: 10,
        };
        assert_eq!(
            error.to_string(),
            "Active text mutation exceeds output_bytes: observed 11, limit 10. This is a hard per-document limit; shorten the indexed text."
        );
        assert_eq!(
            error.index_error_code(),
            Some("active_text_mutation_limit_exceeded")
        );
    }
}
