mod bounds;
mod value;

pub(crate) use value::RangeLiteralRef;

pub use bounds::{BoundInclusivity, IndexBetweenRange, IndexBound, IndexRange, RangeWidth};
pub use value::{RangeIndexF32, RangeIndexF64, RangeIndexLiteral, RangeIndexValue};
