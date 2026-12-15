//! Vector value types that carry no behaviour above storage.
//!
//! This module imports nothing from the rest of the crate, so `config`,
//! `error`, `encoding` and `index_lifecycle` can name these types without
//! depending on `search`. `crate::search::vector` re-exports each of them
//! under its public path.

mod dimension;
mod error;
mod metric;
pub mod parameters;

pub use dimension::{VectorDimension, VectorDimensionError, VectorDimensionMismatch};
pub use error::{
    VectorConfigError, VectorItemDecodeError, VectorMagnitudeDomainError, VectorValidationError,
};
pub use metric::VectorDistanceMetric;
