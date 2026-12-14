//! Deprecated stored-value paths.

#![allow(deprecated, unused_imports)]

#[deprecated(note = "use encoding::v2::values::edge_endpoints")]
pub(crate) mod edge_endpoints {
    #[deprecated(note = "use encoding::v2::values::edge_endpoints")]
    pub(crate) use crate::encoding::v2::values::edge_endpoints::*;
}

#[deprecated(note = "use encoding::v2::values::adjacency")]
pub mod edges {
    #[deprecated(note = "use encoding::v2::values::adjacency")]
    pub use crate::encoding::v2::values::adjacency::*;
}

#[deprecated(note = "use encoding::v2::values::id_allocation")]
pub(crate) mod id_allocation {
    #[deprecated(note = "use encoding::v2::values::id_allocation")]
    pub(crate) use crate::encoding::v2::values::id_allocation::*;
}

#[cfg(test)]
#[deprecated(note = "use encoding::v2::values::indexes::text")]
pub(crate) mod text_index {
    #[deprecated(note = "use encoding::v2::legacy::text")]
    pub(crate) use crate::encoding::v2::legacy::text::{
        live_state::encode_for_retained_api as encode_live_state,
        manifest::encode_for_contract as encode_manifest,
        version_counter::encode_for_contract as encode_version_counter,
    };
}

#[deprecated(note = "use encoding::v2::values::indexes::vector")]
pub mod vectors {
    #[deprecated(note = "use encoding::v2::values::indexes::vector::markers")]
    pub(crate) mod markers {
        #[deprecated(note = "use encoding::v2::legacy::vector::transaction_guard")]
        pub(crate) use crate::encoding::v2::legacy::vector::transaction_guard::decode_active_txn_guard;
        #[cfg(test)]
        #[deprecated(note = "use encoding::v2::legacy::vector::transaction_guard")]
        pub(crate) use crate::encoding::v2::legacy::vector::transaction_guard::encode_active_txn_guard;
        #[deprecated(note = "use encoding::v2::values::indexes::vector::markers")]
        pub(crate) use crate::encoding::v2::values::indexes::vector::markers::*;
    }
    #[deprecated(note = "use encoding::v2::values::indexes::vector::metadata")]
    pub(crate) mod metadata {
        #[deprecated(note = "use encoding::v2::legacy::vector::metadata")]
        pub(crate) use crate::encoding::v2::legacy::vector::metadata::decode_legacy_metadata;
        #[cfg(test)]
        #[deprecated(note = "use encoding::v2::legacy::vector::metadata")]
        pub(crate) use crate::encoding::v2::legacy::vector::metadata::encode_legacy_metadata_for_contract;
        #[deprecated(note = "use encoding::v2::values::indexes::vector::metadata")]
        pub(crate) use crate::encoding::v2::values::indexes::vector::metadata::*;
    }
    #[deprecated(note = "use encoding::v2::values::indexes::vector::simhash")]
    pub(crate) mod simhash {
        #[deprecated(note = "use encoding::v2::values::indexes::vector::simhash")]
        pub(crate) use crate::encoding::v2::values::indexes::vector::simhash::*;
    }
}
