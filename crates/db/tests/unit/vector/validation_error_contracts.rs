//! What a client is shown for every vector validation failure.
//!
//! A vector can be rejected on three paths: as a query argument, as a written
//! property, and as a stored row being decoded. Query and write rejections use
//! one conversion into [`HelixDbError`]; a stored row is converted into
//! [`VectorItemDecodeError`] first. Each case runs the real validator and the
//! real row decoder, converts the failure the way its path does, and pins the
//! message, the error code, and the statuses both transports derive from that
//! code.
//!
//! No vector that fits in memory makes the magnitude limit underivable, so
//! that failure is pinned on the two conversions themselves.

use super::domain::VectorMagnitudeDomainError;
use super::*;
use crate::encoding::v2::values::indexes::vector as vector_values;
use crate::error::HelixDbError;
use crate::query_service::QueryServiceError;

/// Everything a caller can observe about one database error.
#[derive(Debug, PartialEq)]
struct ClientView {
    message: String,
    code: &'static str,
    http_status: u16,
    grpc_code: i32,
    retryable: Option<bool>,
    invalid_vector_input: bool,
}

impl ClientView {
    /// Reads an error the way the HTTP and gRPC transports do.
    fn of(error: HelixDbError) -> Self {
        let message = error.to_string();
        let invalid_vector_input = error.is_invalid_vector_input();
        assert_eq!(error.index_error_code(), None, "{message}");
        let error = QueryServiceError::Db(error);
        assert_eq!(error.to_string(), format!("db error: {message}"));
        let code = error.error_code();
        let class = code.failure_class();
        Self {
            message,
            code: code.as_str(),
            http_status: class.http_status(),
            grpc_code: class.grpc_code(),
            retryable: class.retryable(),
            invalid_vector_input,
        }
    }

    /// A caller mistake: HTTP 400 and gRPC `INVALID_ARGUMENT`.
    fn rejected(message: &str, code: &'static str) -> Self {
        Self {
            message: message.to_owned(),
            code,
            http_status: 400,
            grpc_code: 3,
            retryable: None,
            invalid_vector_input: true,
        }
    }

    /// A database fault: HTTP 500 and gRPC `INTERNAL`.
    fn internal(message: &str) -> Self {
        Self {
            message: message.to_owned(),
            code: "internal_error",
            http_status: 500,
            grpc_code: 13,
            retryable: None,
            invalid_vector_input: false,
        }
    }
}

/// Decodes a row holding `values` under `metric` and returns why it failed.
fn stored_row_failure(
    metric: VectorDistanceMetric,
    values: &[f32],
    dimension: VectorDimension,
) -> VectorItemDecodeError {
    fn decode<D: Distance>(values: &[f32], dimension: VectorDimension) -> VectorItemDecodeError {
        decode_item::<D>(&encode_item(&Item::<D>::new(values.to_vec())), dimension)
            .expect_err("the stored row is invalid")
    }
    match metric {
        VectorDistanceMetric::Cosine => decode::<distance::Cosine>(values, dimension),
        VectorDistanceMetric::Euclidean => decode::<distance::Euclidean>(values, dimension),
        VectorDistanceMetric::Manhattan => decode::<distance::Manhattan>(values, dimension),
    }
}

#[test]
fn every_rejected_vector_keeps_its_message_code_and_statuses_on_each_path() {
    struct Case {
        name: &'static str,
        metric: VectorDistanceMetric,
        values: &'static [f32],
        request: ClientView,
        stored_row: ClientView,
    }

    let cases = [
        Case {
            name: "dimension mismatch",
            metric: VectorDistanceMetric::Euclidean,
            values: &[1.0, 2.0],
            request: ClientView::rejected(
                "Invalid vector dimension: expected 3, got 2",
                "invalid_vector_dimension",
            ),
            stored_row: ClientView::internal(
                "Invalid vector item: vector item dimension mismatch: expected 3, got 2",
            ),
        },
        Case {
            name: "not a number",
            metric: VectorDistanceMetric::Euclidean,
            values: &[1.0, f32::NAN, 3.0],
            request: ClientView::rejected(
                "Invalid vector component at index 1: value must be finite",
                "invalid_vector_component",
            ),
            stored_row: ClientView::internal(
                "Invalid vector item: vector item component 1 is not finite",
            ),
        },
        Case {
            name: "infinite",
            metric: VectorDistanceMetric::Cosine,
            values: &[1.0, 2.0, f32::NEG_INFINITY],
            request: ClientView::rejected(
                "Invalid vector component at index 2: value must be finite",
                "invalid_vector_component",
            ),
            stored_row: ClientView::internal(
                "Invalid vector item: vector item component 2 is not finite",
            ),
        },
        Case {
            name: "zero-norm cosine",
            metric: VectorDistanceMetric::Cosine,
            values: &[0.0, -0.0, 0.0],
            request: ClientView::rejected(
                "Invalid cosine vector: norm must be non-zero",
                "zero_norm_cosine_vector",
            ),
            stored_row: ClientView::internal(
                "Invalid vector item: cosine vector item norm must be non-zero",
            ),
        },
        Case {
            name: "Euclidean magnitude",
            metric: VectorDistanceMetric::Euclidean,
            values: &[1.0, -1e19, 0.0],
            request: ClientView::rejected(
                "Euclidean vector dimension 3 component 1 magnitude 10000000000000000000 \
                 exceeds inclusive maximum 3765425700000000000",
                "vector_component_magnitude_exceeded",
            ),
            stored_row: ClientView::internal(
                "Invalid vector item: Euclidean vector item dimension 3 component 1 magnitude \
                 10000000000000000000 exceeds inclusive maximum 3765425700000000000",
            ),
        },
        Case {
            name: "Manhattan magnitude",
            metric: VectorDistanceMetric::Manhattan,
            values: &[3e37, 0.0, 0.0],
            request: ClientView::rejected(
                "Manhattan vector dimension 3 component 0 magnitude \
                 30000000000000000000000000000000000000 exceeds inclusive maximum \
                 28356862000000000000000000000000000000",
                "vector_component_magnitude_exceeded",
            ),
            stored_row: ClientView::internal(
                "Invalid vector item: Manhattan vector item dimension 3 component 0 magnitude \
                 30000000000000000000000000000000000000 exceeds inclusive maximum \
                 28356862000000000000000000000000000000",
            ),
        },
    ];

    let dimension = VectorDimension::try_new(3).unwrap();
    for Case {
        name,
        metric,
        values,
        request,
        stored_row,
    } in cases
    {
        let Err(rejection) = ValidatedMetricVector::try_from_slice(values, metric, dimension)
        else {
            panic!("{name}: the vector was accepted");
        };
        assert_eq!(
            ClientView::of(HelixDbError::from(rejection.clone())),
            request,
            "{name}: query argument or written property"
        );
        assert_eq!(
            ClientView::of(HelixDbError::from(stored_row_failure(
                metric, values, dimension
            ))),
            stored_row,
            "{name}: decoded stored row"
        );
        assert_eq!(
            ClientView::of(HelixDbError::from(VectorItemDecodeError::from(rejection))),
            stored_row,
            "{name}: stored row conversion"
        );
    }
}

#[test]
fn an_underivable_magnitude_limit_keeps_each_paths_own_report() {
    for (cause, request_message) in [
        (
            VectorMagnitudeDomainError::DimensionArithmeticOverflow {
                dimension: usize::MAX,
            },
            format!(
                "Storage invariant violated: vector magnitude limit arithmetic overflowed for \
                 dimension {}",
                usize::MAX
            ),
        ),
        (
            VectorMagnitudeDomainError::InvalidComputedLimit {
                metric: VectorDistanceMetric::Manhattan,
                dimension: 7,
            },
            "Storage invariant violated: invalid Manhattan vector magnitude limit for dimension 7"
                .to_owned(),
        ),
    ] {
        let rejection = VectorValidationError::MagnitudeDomain(cause);
        assert_eq!(
            ClientView::of(HelixDbError::from(rejection.clone())),
            ClientView::internal(&request_message),
            "{cause:?}: query argument or written property"
        );
        assert_eq!(
            ClientView::of(HelixDbError::from(VectorItemDecodeError::from(rejection))),
            ClientView::internal("Invalid vector item: vector item dimension arithmetic overflow"),
            "{cause:?}: stored row"
        );
    }
}

#[test]
fn a_malformed_stored_row_keeps_its_message_and_internal_status() {
    let dimension = VectorDimension::try_new(3).unwrap();
    let encoded = encode_item(&Item::<distance::Cosine>::new(vec![1.0, 2.0, 3.0]));
    let header_bytes = vector_values::item::HEADER_LEN;
    let mut wrong_header = encoded.to_vec();
    wrong_header[0] ^= 1;

    for (row, message) in [
        (
            &encoded[..header_bytes - 1],
            format!(
                "Invalid vector item: vector item header too short: expected {header_bytes} \
                 bytes, got {}",
                header_bytes - 1
            ),
        ),
        (
            &wrong_header[..],
            "Invalid vector item: vector item header does not match its payload and bound \
             metric semantic"
                .to_owned(),
        ),
    ] {
        let failure = decode_item::<distance::Cosine>(row, dimension)
            .expect_err("the stored row is malformed");
        assert_eq!(
            ClientView::of(HelixDbError::from(failure)),
            ClientView::internal(&message)
        );
    }

    let ragged_payload = decode_item::<distance::Cosine>(&encoded[..encoded.len() - 1], dimension)
        .expect_err("the payload does not hold whole components");
    assert_eq!(
        ClientView::of(HelixDbError::from(ragged_payload)),
        ClientView::internal(
            "Invalid vector item: invalid vector item payload: Slice of bytes contains 3 too \
             many bytes to be decoded with the f32 codec."
        )
    );
}
