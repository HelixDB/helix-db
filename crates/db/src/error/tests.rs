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
        .all(|error| error.error_code().failure_class()
            == error_code::QueryFailureClass::InvalidRequest));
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
