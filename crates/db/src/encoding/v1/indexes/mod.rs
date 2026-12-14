//! Deprecated property-index key paths.

#![allow(deprecated, unused_imports)]

#[deprecated(note = "use encoding::v2::keys::indexes::range")]
pub(crate) mod range {
    #[deprecated(note = "use encoding::v2::keys::indexes::range")]
    pub(crate) use crate::encoding::v2::keys::indexes::range::*;
}

#[deprecated(note = "use encoding::v2::keys::indexes")]
pub(crate) use crate::encoding::v2::keys::indexes::{EdgeDirection, PropertyIndexKey as IndexKey};
