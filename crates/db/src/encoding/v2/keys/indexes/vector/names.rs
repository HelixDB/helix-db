//! Physical names of pre-V2 vector indexes and the index id derived from one.
//!
//! A legacy vector index stores its physical name in its metadata row, and
//! the xxh3-64 of that name is the `index_id` of every key of the index
//! ([`crate::encoding::v2::keys::indexes::vector`]). A V2 generation is
//! allocated its id instead and never hashes a name.
//!
//! The module sits with the keys, not under `legacy`: the lifecycle code that
//! adopts and retires named indexes, and fixtures that need the id of a named
//! index, read it without depending on the retired row formats.
//!
//! The names embed hashes from
//! [`crate::encoding::v2::keys::indexes::component_hash`].

use crate::config::VectorElementType;
use crate::encoding::property::property_value::PropertyValue;
use crate::encoding::v2::keys::indexes::component_hash::{
    hash_index_component, hash_property_value_component,
};

/// Build a deterministic vector index name from element type, label, and property.
///
/// This keeps index names compact by hashing label and property values.
///
/// ```
/// use db::config::VectorElementType;
/// use db::search::vector_index_name;
///
/// assert_eq!(
///     vector_index_name(VectorElementType::Node, "Document", "embedding"),
///     "vec:n:6eed39d58ed1b9e7:b37be1bb84a85e61"
/// );
/// ```
pub fn vector_index_name(element_type: VectorElementType, label: &str, property: &str) -> String {
    let label_hash = hash_index_component(label);
    let prop_hash = hash_index_component(property);
    let prefix = match element_type {
        VectorElementType::Node => 'n',
        VectorElementType::Edge => 'e',
    };
    format!("vec:{}:{:016x}:{:016x}", prefix, label_hash, prop_hash)
}

/// Build a deterministic multitenant vector index name.
pub(crate) fn vector_tenant_index_name(
    element_type: VectorElementType,
    label: &str,
    property: &str,
    tenant_property: &str,
    tenant_value: &PropertyValue,
) -> String {
    let label_hash = hash_index_component(label);
    let prop_hash = hash_index_component(property);
    let tenant_prop_hash = hash_index_component(tenant_property);
    let tenant_value_hash = hash_property_value_component(tenant_value);
    let prefix = match element_type {
        VectorElementType::Node => 'n',
        VectorElementType::Edge => 'e',
    };
    format!(
        "vecmt:{}:{:016x}:{:016x}:{:016x}:{:016x}",
        prefix, label_hash, prop_hash, tenant_prop_hash, tenant_value_hash
    )
}

/// Build the deterministic prefix shared by all tenant partitions for a vector definition.
pub(crate) fn vector_tenant_index_name_prefix(
    element_type: VectorElementType,
    label: &str,
    property: &str,
    tenant_property: &str,
) -> String {
    let label_hash = hash_index_component(label);
    let prop_hash = hash_index_component(property);
    let tenant_prop_hash = hash_index_component(tenant_property);
    let prefix = match element_type {
        VectorElementType::Node => 'n',
        VectorElementType::Edge => 'e',
    };
    format!(
        "vecmt:{}:{:016x}:{:016x}:{:016x}:",
        prefix, label_hash, prop_hash, tenant_prop_hash
    )
}

/// Compute a stable 64-bit index identifier from index name.
///
/// This is the `index_id` field of every key of a legacy vector index.
#[inline]
pub(crate) fn index_id_from_name(name: &str) -> u64 {
    xxhash_rust::xxh3::xxh3_64(name.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A physical vector index name is stored in the index's metadata row,
    /// and its xxh3-64 is the index id in every key of a legacy vector index.
    #[test]
    fn vector_physical_names_and_index_ids_are_frozen() {
        let node = vector_index_name(VectorElementType::Node, "Document", "embedding");
        let edge = vector_index_name(VectorElementType::Edge, "Document", "embedding");
        let tenant = vector_tenant_index_name(
            VectorElementType::Node,
            "Document",
            "embedding",
            "tenant",
            &PropertyValue::String("acme".to_string()),
        );
        let prefix = vector_tenant_index_name_prefix(
            VectorElementType::Node,
            "Document",
            "embedding",
            "tenant",
        );
        assert_eq!(
            [
                node.as_str(),
                edge.as_str(),
                tenant.as_str(),
                prefix.as_str()
            ],
            [
                "vec:n:6eed39d58ed1b9e7:b37be1bb84a85e61",
                "vec:e:6eed39d58ed1b9e7:b37be1bb84a85e61",
                "vecmt:n:6eed39d58ed1b9e7:b37be1bb84a85e61:b20d60a585b67697:2501cdcfce0da113",
                "vecmt:n:6eed39d58ed1b9e7:b37be1bb84a85e61:b20d60a585b67697:",
            ]
        );
        assert_eq!(
            [&node, &edge, &tenant].map(|name| format!("{:#018x}", index_id_from_name(name))),
            [
                "0x3fd3f312701d8ca1",
                "0xc36b5f2e1b089cbd",
                "0xf9e1e4dc07f8aff1"
            ]
        );
    }

    #[test]
    fn test_index_id_deterministic() {
        let id_a = index_id_from_name("idx");
        let id_b = index_id_from_name("idx");
        let id_c = index_id_from_name("other_idx");

        assert_eq!(id_a, id_b);
        assert_ne!(id_a, id_c);
    }
}
