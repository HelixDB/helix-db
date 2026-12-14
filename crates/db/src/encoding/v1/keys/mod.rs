//! Deprecated graph-key paths.

#![allow(deprecated, unused_imports)]

#[deprecated(note = "use encoding::v2::keys::scope")]
pub mod tenant {
    #[deprecated(note = "use encoding::v2::keys::scope")]
    pub use crate::encoding::v2::keys::scope::*;
}

#[deprecated(note = "use encoding::v2::keys::indexes::vector")]
pub(crate) mod vectors {
    #[deprecated(note = "use encoding::v2::keys::indexes::vector")]
    pub(crate) use crate::encoding::v2::keys::indexes::vector::*;
    #[deprecated(
        note = "use encoding::v2::legacy::vector::transaction_guard::LegacyVectorTxnGuardKey"
    )]
    pub(crate) use crate::encoding::v2::legacy::vector::transaction_guard::LegacyVectorTxnGuardKey as VectorTxnGuardKey;
}

#[deprecated(note = "use encoding::v2::keys")]
pub(crate) use crate::encoding::v2::keys::{
    AdjacencyKey, DataKey as Key, DataKeyKind, EdgeEndpointsKey, EdgePairIndexKey,
    EdgePropertyByIdKey, KeyPrefix, MetadataKey, NodePropertyKey,
};
#[deprecated(note = "use encoding::v2::legacy::edge_property_pair::LegacyEdgePropertyPairKey")]
pub(crate) use crate::encoding::v2::legacy::edge_property_pair::LegacyEdgePropertyPairKey as EdgePropertyPairKey;
