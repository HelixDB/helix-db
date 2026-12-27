//! Stable UniFFI error categories for database failures.
//!
//! This module is the contract boundary between detailed Rust database errors
//! and the smaller error vocabulary exposed to foreign-language callers.
//! Configuration and request mistakes remain actionable to the caller, while
//! corrupt persisted vector rows and fail-closed lifecycle cutover states are
//! reported as internal failures. Query planning failures surface as `Planner`
//! and keep the planner's own error code.

use db::encoding::error::EncodingError;
use db::error::HelixDbError;
use db::search::vector::VectorValidationError;
use helix_ast::error_code;
use thiserror::Error;

/// Error type returned by the HelixDB UniFFI bindings.
#[derive(Debug, Error, uniffi::Error)]
pub enum HelixError {
    /// Invalid configuration.
    #[error("{msg}")]
    InvalidConfig { error: String, msg: String },

    /// Invalid request body or API usage.
    #[error("{msg}")]
    InvalidRequest { error: String, msg: String },

    /// Query planning failed.
    #[error("{msg}")]
    Planner { error: String, msg: String },

    /// Storage failed.
    #[error("{msg}")]
    Storage { error: String, msg: String },

    /// Transaction failed.
    #[error("{msg}")]
    Transaction { error: String, msg: String },

    /// Internal failure.
    #[error("{msg}")]
    Internal { error: String, msg: String },
}

impl From<db::cypher::Error> for HelixError {
    /// A Cypher diagnostic keeps its category, phase and detail in the error
    /// code, as `category:phase:detail` in lower snake case; storage failures
    /// classify exactly as native query failures do.
    fn from(error: db::cypher::Error) -> Self {
        match error {
            db::cypher::Error::Storage(error) => Self::from(error),
            db::cypher::Error::Query(error) => Self::InvalidRequest {
                error: error.code(),
                msg: error.message,
            },
            db::cypher::Error::Json(error) => Self::Internal {
                error: "response_serialization_error".into(),
                msg: error.to_string(),
            },
        }
    }
}

impl HelixError {
    /// A Cypher request body that is not the `POST /v2/cypher` JSON contract.
    pub(crate) fn invalid_cypher_json(error: serde_json::Error) -> Self {
        Self::InvalidRequest {
            error: "invalid_cypher_json".into(),
            msg: error.to_string(),
        }
    }

    /// A SQL request body that is not the `POST /v2/sql` JSON contract.
    pub(crate) fn invalid_sql_json(error: serde_json::Error) -> Self {
        Self::InvalidRequest {
            error: "invalid_sql_json".into(),
            msg: error.to_string(),
        }
    }
}

impl From<HelixDbError> for HelixError {
    /// Classifies a detailed database error without exposing Rust-only payload types.
    ///
    /// The original display message is retained for diagnostics. The category
    /// distinguishes caller-correctable failures (invalid input, missing
    /// elements, a duplicate unique value, active-text admission) from invalid
    /// stored vector rows, which indicate an internal invariant violation
    /// rather than malformed foreign-language API usage. A write that loses a
    /// commit conflict arrives as a storage error and is a transaction failure
    /// here. Retryable request-view changes are too, so foreign callers can
    /// apply one retry policy to both.
    fn from(error: HelixDbError) -> Self {
        let error_code = error.error_code().to_string();
        let msg = error.to_string();
        match error {
            HelixDbError::Config(_)
            | HelixDbError::InvalidVectorConfig(_)
            | HelixDbError::IndexDefinitionConflict { .. } => Self::InvalidConfig {
                error: error_code,
                msg,
            },
            HelixDbError::Planner(_) => Self::Planner {
                error: error_code,
                msg,
            },
            HelixDbError::Query(_)
            | HelixDbError::Evaluation(_)
            | HelixDbError::UnboundParameter { .. }
            | HelixDbError::InvalidGrepPattern(_)
            | HelixDbError::InvalidQueryJson(_)
            | HelixDbError::Encoding(EncodingError::InvalidTenantId(_))
            | HelixDbError::IndexBusy { .. }
            | HelixDbError::IndexBuildBlocked { .. }
            | HelixDbError::IndexOperationNotFound { .. }
            | HelixDbError::IndexOperationNotAbortable { .. }
            | HelixDbError::ActiveTextMutationLimitExceeded { .. }
            | HelixDbError::QueryMemoryLimitExceeded
            | HelixDbError::InvalidIndexSourceData { .. }
            | HelixDbError::SecondaryIndexValue(_)
            | HelixDbError::SecondaryLifecycleSteppingRequiresDisabledMode
            | HelixDbError::MigrationSteppingRequiresDisabledMode
            | HelixDbError::IndexOperationBatchTooLarge { .. }
            | HelixDbError::InvalidNodeId(_)
            | HelixDbError::NodeNotFound(_)
            | HelixDbError::EdgeNotFound { .. }
            | HelixDbError::IndexAlreadyExists(_)
            | HelixDbError::IndexNotFound(_)
            | HelixDbError::UniqueConstraintViolation { .. }
            | HelixDbError::UnsupportedUniqueIndexValueType { .. }
            | HelixDbError::InvalidVector(
                VectorValidationError::DimensionMismatch(_)
                | VectorValidationError::NonFiniteComponent { .. }
                | VectorValidationError::ComponentMagnitudeExceeded { .. }
                | VectorValidationError::ZeroNormCosineVector,
            ) => Self::InvalidRequest {
                error: error_code,
                msg,
            },
            HelixDbError::WriterModeRequired { .. } | HelixDbError::ReaderModeRequired { .. } => {
                Self::InvalidRequest {
                    error: error_code,
                    msg,
                }
            }
            HelixDbError::TransactionConflict(_)
            | HelixDbError::RequestReadViewChanged
            | HelixDbError::StaleIndexGeneration { .. }
            | HelixDbError::IndexBackpressure { .. } => Self::Transaction {
                error: error_code,
                msg,
            },
            HelixDbError::Storage(_) if error.is_transaction_conflict() => Self::Transaction {
                error: error_code,
                msg,
            },
            HelixDbError::Storage(_)
            | HelixDbError::ObjectStore(_)
            | HelixDbError::DatabaseClosed => Self::Storage {
                error: error_code,
                msg,
            },
            HelixDbError::Encoding(_)
            | HelixDbError::InvalidVectorItem(_)
            | HelixDbError::InvalidVector(VectorValidationError::MagnitudeDomain(_))
            | HelixDbError::IndexLifecycleUnavailable { .. }
            | HelixDbError::InvalidIndexV2Model(_)
            | HelixDbError::WriterFencedCommitOutcomeUnknown
            | HelixDbError::MigrationRequired { .. }
            | HelixDbError::WriterMigrationRequired { .. }
            | HelixDbError::UnsupportedIndexStorageVersion { .. }
            | HelixDbError::IdentifierExhausted(_)
            | HelixDbError::IdentifierAllocationFailed { .. }
            | HelixDbError::IndexCatalogCorruption(_)
            | HelixDbError::LegacyZeroNormCosineVector { .. }
            | HelixDbError::QueryDeadlineExceeded
            | HelixDbError::QueryCancelledByReaderRetirement
            | HelixDbError::InvariantViolation(_) => Self::Internal {
                error: error_code,
                msg,
            },
        }
    }
}

impl From<tokio::task::JoinError> for HelixError {
    /// Converts a failed binding-runtime task without unwinding across FFI.
    fn from(error: tokio::task::JoinError) -> Self {
        Self::Internal {
            error: error_code::QueryErrorCode::InternalError.to_string(),
            msg: format!("embedded runtime task failed: {error}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use db::error::SecondaryIndexValueError;
    use db::search::vector::{
        VectorConfigError, VectorDimensionMismatch, VectorDistanceMetric, VectorItemDecodeError,
        VectorMagnitudeDomainError,
    };

    use super::*;

    #[test]
    fn vector_errors_preserve_caller_vs_storage_ownership() {
        assert!(matches!(
            HelixError::from(HelixDbError::InvalidVectorConfig(
                VectorConfigError::EmptyIndexName
            )),
            HelixError::InvalidConfig { .. }
        ));
        assert!(matches!(
            HelixError::from(HelixDbError::InvalidVector(
                VectorValidationError::DimensionMismatch(VectorDimensionMismatch {
                    expected: 3,
                    actual: 2,
                })
            )),
            HelixError::InvalidRequest { .. }
        ));
        assert!(matches!(
            HelixError::from(HelixDbError::InvalidVector(
                VectorValidationError::NonFiniteComponent { index: 0 }
            )),
            HelixError::InvalidRequest { .. }
        ));
        assert!(matches!(
            HelixError::from(HelixDbError::InvalidVector(
                VectorValidationError::ComponentMagnitudeExceeded {
                    metric: VectorDistanceMetric::Euclidean,
                    dimension: 3,
                    component_index: 1,
                    observed_magnitude: 4.0,
                    inclusive_maximum: 3.0,
                }
            )),
            HelixError::InvalidRequest { .. }
        ));
        assert!(matches!(
            HelixError::from(HelixDbError::InvalidVector(
                VectorValidationError::ZeroNormCosineVector
            )),
            HelixError::InvalidRequest { .. }
        ));
        assert!(matches!(
            HelixError::from(HelixDbError::InvalidVectorItem(
                VectorItemDecodeError::HeaderMismatch
            )),
            HelixError::Internal { .. }
        ));
        // A limit that cannot be derived is not the caller's mistake.
        assert!(matches!(
            HelixError::from(HelixDbError::InvalidVector(
                VectorValidationError::MagnitudeDomain(
                    VectorMagnitudeDomainError::InvalidComputedLimit {
                        metric: VectorDistanceMetric::Manhattan,
                        dimension: 7,
                    }
                )
            )),
            HelixError::Internal { error, msg }
                if error == "internal_error"
                    && msg == "Storage invariant violated: invalid Manhattan vector magnitude \
                               limit for dimension 7"
        ));
    }

    #[test]
    fn caller_correctable_conflicts_and_missing_elements_are_invalid_requests() {
        for (error, code) in [
            (
                HelixDbError::UniqueConstraintViolation {
                    element: db::error::ElementKind::Node,
                    label: "User".to_string(),
                    property: "email".to_string(),
                    value: "<hashed secondary value>".to_string(),
                    existing_id: 1,
                    attempted_id: 2,
                },
                "unique_constraint_violation",
            ),
            (
                HelixDbError::UniqueConstraintViolation {
                    element: db::error::ElementKind::Edge,
                    label: "PAID".to_string(),
                    property: "eventId".to_string(),
                    value: "<hashed secondary value>".to_string(),
                    existing_id: 5,
                    attempted_id: 7,
                },
                "unique_constraint_violation",
            ),
            (
                HelixDbError::UnsupportedUniqueIndexValueType {
                    element: db::error::ElementKind::Edge,
                    label: "PAID".to_string(),
                    property: "eventId".to_string(),
                    entity_id: 7,
                    value_type: "F64".to_string(),
                },
                "unsupported_unique_index_value_type",
            ),
            (HelixDbError::NodeNotFound(7), "node_not_found"),
            (
                HelixDbError::IndexNotFound("documents".to_string()),
                "index_not_found",
            ),
            (
                HelixDbError::UnboundParameter {
                    used_as: db::error::ParameterUse::Value,
                    name: "ids".to_string(),
                },
                "unbound_parameter",
            ),
            (
                HelixDbError::Evaluation(db::error::EvaluationError::OperandType {
                    operand: db::error::EvaluationOperand::ArithmeticLeft,
                    found: "String",
                }),
                "type_error",
            ),
            (
                HelixDbError::Evaluation(db::error::EvaluationError::ZeroDivisor {
                    operation: db::error::DivisionOperation::Remainder,
                }),
                "arithmetic_error",
            ),
        ] {
            assert!(matches!(
                HelixError::from(error),
                HelixError::InvalidRequest { error, .. } if error == code
            ));
        }
    }

    #[test]
    fn request_read_view_changes_are_retryable_transaction_failures() {
        assert!(matches!(
            HelixError::from(HelixDbError::RequestReadViewChanged),
            HelixError::Transaction { .. }
        ));
        assert!(matches!(
            HelixError::from(HelixDbError::IndexBackpressure {
                scope: db::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
                index_id: 7,
                resource: db::error::IndexBackpressureResource::PendingMembers,
                requested: 2,
                limit: 1,
            }),
            HelixError::Transaction { error, .. } if error == "index_backpressure"
        ));
    }

    #[test]
    fn a_blocked_build_refusal_is_an_invalid_request_naming_its_operation() {
        let operation_id = "0b6f4c1e-5d0a-4a43-9e57-3f2d1c0b9a87";
        assert!(matches!(
            HelixError::from(HelixDbError::IndexBuildBlocked {
                scope: db::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
                index_id: 7,
                operation_id: operation_id.to_string(),
                resource: db::error::IndexBackpressureResource::PendingMembers,
                requested: 2,
                limit: 1,
            }),
            HelixError::InvalidRequest { error, msg }
                if error == "index_build_blocked" && msg.contains(operation_id)
        ));
    }

    #[test]
    fn query_deadlines_do_not_expand_the_stable_binding_error_contract() {
        assert!(matches!(
            HelixError::from(HelixDbError::QueryDeadlineExceeded),
            HelixError::Internal { error, msg }
                if error == "query_deadline_exceeded" && msg.contains("deadline")
        ));
    }

    #[test]
    fn reader_retirement_does_not_expand_the_stable_binding_error_contract() {
        assert!(matches!(
            HelixError::from(HelixDbError::QueryCancelledByReaderRetirement),
            HelixError::Internal { error, msg }
                if error == "query_cancelled_by_reader_retirement"
                    && msg.contains("reader is retiring")
        ));
    }

    #[test]
    fn active_text_resource_limits_are_invalid_requests() {
        use db::error::ActiveTextMutationResource;
        for resource in [
            ActiveTextMutationResource::Entities,
            ActiveTextMutationResource::AnalysisBytes,
            ActiveTextMutationResource::InputBytes,
            ActiveTextMutationResource::OutputOperations,
            ActiveTextMutationResource::OutputBytes,
            ActiveTextMutationResource::SplitBytes,
            ActiveTextMutationResource::RetainedSplitBytes,
            ActiveTextMutationResource::ManifestPageBytes,
        ] {
            let db_error = HelixDbError::ActiveTextMutationLimitExceeded {
                resource,
                observed: 513,
                limit: 512,
            };
            let expected_message = db_error.to_string();
            let HelixError::InvalidRequest { error, msg } = HelixError::from(db_error) else {
                panic!("a text admission failure is caller-correctable");
            };
            assert_eq!(error, "active_text_mutation_limit_exceeded");
            assert_eq!(msg, expected_message);
            assert!(msg.contains("hard per-document limit"));
        }
    }

    #[test]
    fn invalid_index_source_data_is_an_invalid_request() {
        assert!(matches!(
            HelixError::from(HelixDbError::InvalidIndexSourceData {
                reason: "indexed document is missing its tenant property".to_string(),
            }),
            HelixError::InvalidRequest { error, msg }
                if error == "invalid_index_source_data"
                    && msg.contains("indexed document is missing its tenant property")
        ));
    }

    #[test]
    fn stale_index_handles_are_retryable_transaction_failures() {
        assert!(matches!(
            HelixError::from(HelixDbError::StaleIndexGeneration {
                index_id: 1,
                generation: 2,
                record_revision: 3,
            }),
            HelixError::Transaction { .. }
        ));
    }

    #[test]
    fn fenced_commit_outcomes_are_terminal_internal_failures() {
        assert!(matches!(
            HelixError::from(HelixDbError::WriterFencedCommitOutcomeUnknown),
            HelixError::Internal { .. }
        ));
    }

    #[test]
    fn lifecycle_unavailable_failures_remain_internal() {
        assert!(matches!(
            HelixError::from(HelixDbError::IndexLifecycleUnavailable {
                family: db::error::IndexFamily::Text,
                reason: db::error::IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
            }),
            HelixError::Internal { .. }
        ));
    }

    #[test]
    fn reader_mode_requirements_remain_caller_actionable() {
        assert!(matches!(
            HelixError::from(HelixDbError::ReaderModeRequired { actual: "writer" }),
            HelixError::InvalidRequest { .. }
        ));
    }
    #[test]
    fn lifecycle_control_rejections_remain_caller_actionable() {
        assert!(matches!(
            HelixError::from(HelixDbError::IndexBusy { state: "building" }),
            HelixError::InvalidRequest { .. }
        ));
        assert!(matches!(
            HelixError::from(HelixDbError::IndexOperationNotFound {
                operation_id: "018f0c58-6bc7-7c56-8d3d-9c5f18a0f001".to_string(),
            }),
            HelixError::InvalidRequest { .. }
        ));
        assert!(matches!(
            HelixError::from(HelixDbError::IndexOperationNotAbortable {
                operation_id: "018f0c58-6bc7-7c56-8d3d-9c5f18a0f001".to_string(),
                reason: "successful build",
            }),
            HelixError::InvalidRequest { .. }
        ));
    }

    #[tokio::test]
    async fn binding_runtime_task_failure_is_an_internal_error() {
        let error = tokio::spawn(async { panic!("induced binding task failure") })
            .await
            .expect_err("induced task panic returns a join error");

        assert!(matches!(
            HelixError::from(error),
            HelixError::Internal { error, msg }
                if error == "internal_error" && msg.contains("embedded runtime task failed")
        ));
    }

    #[test]
    fn explicit_control_errors_remain_caller_actionable() {
        assert!(matches!(
            HelixError::from(HelixDbError::SecondaryIndexValue(
                SecondaryIndexValueError::NaNRangeValue
            )),
            HelixError::InvalidRequest { .. }
        ));
        assert!(matches!(
            HelixError::from(HelixDbError::SecondaryLifecycleSteppingRequiresDisabledMode),
            HelixError::InvalidRequest { .. }
        ));
        assert!(matches!(
            HelixError::from(HelixDbError::MigrationSteppingRequiresDisabledMode),
            HelixError::InvalidRequest { error, .. }
                if error == "migration_stepping_requires_disabled_mode"
        ));
    }
}
