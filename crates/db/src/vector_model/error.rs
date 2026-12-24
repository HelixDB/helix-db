//! Why a vector, a stored vector row, or a vector index configuration is
//! rejected.
//!
//! The checks that return these errors live in `crate::search::vector`.

use super::parameters::VectorParameterError;
use super::{VectorDimensionError, VectorDimensionMismatch, VectorDistanceMetric};

/// Failure to derive a finite positive component limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum VectorMagnitudeDomainError {
    /// Integer arithmetic could not represent the dimension divisor.
    #[error("vector magnitude limit arithmetic overflowed for dimension {dimension}")]
    DimensionArithmeticOverflow {
        /// Dimension whose checked arithmetic failed.
        dimension: usize,
    },
    /// The formula did not produce a positive finite representable limit.
    #[error("invalid {metric:?} vector magnitude limit for dimension {dimension}")]
    InvalidComputedLimit {
        /// Metric whose formula failed.
        metric: VectorDistanceMetric,
        /// Dimension used by the formula.
        dimension: usize,
    },
}

/// Why a vector cannot be bound to an index's metric and dimension.
///
/// This is the one declaration of the validation cases. `HelixDbError` holds
/// it for a rejected query argument or written property, and
/// `VectorItemDecodeError` holds it for a stored row. Each message is the
/// text a rejected request shows its client; a stored row words the same
/// cases itself.
///
/// ```
/// use db::error::HelixDbError;
/// use db::search::vector::VectorValidationError;
///
/// let error = HelixDbError::from(VectorValidationError::NonFiniteComponent { index: 1 });
/// assert_eq!(
///     error.to_string(),
///     "Invalid vector component at index 1: value must be finite"
/// );
/// assert!(error.is_invalid_vector_input());
/// ```
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum VectorValidationError {
    /// The vector length did not match authoritative metadata.
    #[error("Invalid vector dimension: expected {}, got {}", .0.expected, .0.actual)]
    DimensionMismatch(#[from] VectorDimensionMismatch),
    /// One component was NaN or infinite.
    #[error("Invalid vector component at index {index}: value must be finite")]
    NonFiniteComponent {
        /// Zero-based component offset.
        index: usize,
    },
    /// Cosine distance received a true zero vector.
    #[error("Invalid cosine vector: norm must be non-zero")]
    ZeroNormCosineVector,
    /// A finite component exceeded the inclusive metric/dimension limit.
    #[error(
        "{metric:?} vector dimension {dimension} component {component_index} magnitude {observed_magnitude} exceeds inclusive maximum {inclusive_maximum}"
    )]
    ComponentMagnitudeExceeded {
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
    /// The limit formula could not be evaluated safely.
    // A request reports this as a storage invariant failure with its cause.
    // A stored row words it differently: see `VectorItemDecodeError`.
    #[error("Storage invariant violated: {0}")]
    MagnitudeDomain(#[from] VectorMagnitudeDomainError),
}

/// Invalid vector index configuration decoded from or destined for the current DTO.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum VectorConfigError {
    /// Index identity is empty or whitespace-only.
    #[error("vector index name must not be empty")]
    EmptyIndexName,
    /// Indexed property identity is empty or whitespace-only.
    #[error("vector property name must not be empty")]
    EmptyPropertyName,
    /// Dimension validation failed.
    #[error(transparent)]
    Dimension(#[from] VectorDimensionError),
    /// Numeric parameter validation failed.
    #[error(transparent)]
    Parameter(#[from] VectorParameterError),
    /// Metadata claims populated upper layers without an entry point.
    #[error("vector metadata has max layer {max_layer} but no entry point")]
    MissingEntryPointForPopulatedLayer {
        /// Contradictory maximum layer decoded from metadata.
        max_layer: u16,
    },
}

/// Why current-format vector item bytes could not be bound to an index.
///
/// These errors describe corruption or a semantic mismatch between stored row
/// bytes and validated index metadata. They are separate from the rkyv metadata
/// codec because vector item rows use their existing header-plus-payload layout.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum VectorItemDecodeError {
    /// The row ended before its metric-specific header was complete.
    #[error("vector item header too short: expected {expected} bytes, got {actual}")]
    HeaderTooShort {
        /// Header size required by the bound metric.
        expected: usize,
        /// Bytes available in the row.
        actual: usize,
    },
    /// The payload bytes do not hold whole `f32` components.
    #[error("invalid vector item payload: {0}")]
    InvalidPayload(String),
    /// The decoded vector is outside its index's metric and dimension domain.
    #[error(fmt = fmt_stored_vector_rejection)]
    InvalidVector(#[from] VectorValidationError),
    /// The stored header was not the canonical header for the payload and metric.
    #[error("vector item header does not match its payload and bound metric semantic")]
    HeaderMismatch,
}

/// Words a validation failure the way a stored row reports it.
///
/// Stored rows had these messages before they shared
/// [`VectorValidationError`] with requests, and clients read them after
/// `Invalid vector item: `, so they stay apart from the request wording.
fn fmt_stored_vector_rejection(
    rejection: &VectorValidationError,
    formatter: &mut std::fmt::Formatter<'_>,
) -> std::fmt::Result {
    match rejection {
        VectorValidationError::DimensionMismatch(VectorDimensionMismatch { expected, actual }) => {
            write!(
                formatter,
                "vector item dimension mismatch: expected {expected}, got {actual}"
            )
        }
        VectorValidationError::NonFiniteComponent { index } => {
            write!(formatter, "vector item component {index} is not finite")
        }
        VectorValidationError::ZeroNormCosineVector => {
            formatter.write_str("cosine vector item norm must be non-zero")
        }
        VectorValidationError::ComponentMagnitudeExceeded {
            metric,
            dimension,
            component_index,
            observed_magnitude,
            inclusive_maximum,
        } => write!(
            formatter,
            "{metric:?} vector item dimension {dimension} component {component_index} magnitude {observed_magnitude} exceeds inclusive maximum {inclusive_maximum}"
        ),
        // Differs from a request, which reports a storage invariant failure
        // and keeps the cause.
        VectorValidationError::MagnitudeDomain(_) => {
            formatter.write_str("vector item dimension arithmetic overflow")
        }
    }
}
