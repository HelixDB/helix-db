//! Deprecated property-value paths.

#![allow(deprecated, unused_imports)]

#[deprecated(note = "use encoding::v2::values::property::range_index_value")]
pub(crate) mod range_value {
    #[deprecated(note = "use encoding::v2::values::property::range_index_value")]
    pub(crate) use crate::encoding::v2::values::property::range_index_value::*;
}

#[deprecated(note = "use encoding::v2::values::property")]
pub use crate::encoding::v2::values::property::decode_properties;
#[deprecated(note = "use encoding::v2::values::property")]
pub(crate) use crate::encoding::v2::values::property::{
    encode_index_partition_value, encode_properties,
};
