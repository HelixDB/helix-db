//! The keyed hash behind stored property hashes and index-name components.
//!
//! Equality and range index keys store a hash of the property name and of the
//! value ([`super::hash_property_name`], [`super::hash_property_value`]).
//! Vector and text index names store hashes of their label, property, tenant
//! property and tenant value. Every one of them is computed by
//! [`component_hasher`].

use std::hash::{Hash, Hasher};

use crate::encoding::property::property_value::PropertyValue;

/// SipHash-1-3 with zero keys.
///
/// These hashes are a storage-format contract. `DefaultHasher` currently
/// delegates to the same algorithm and keys, but the standard library does
/// not promise that implementation forever, so both are named here and a
/// compiler upgrade cannot change a stored key or rename an index.
#[inline]
fn component_hasher() -> siphasher::sip::SipHasher13 {
    siphasher::sip::SipHasher13::new_with_keys(0, 0)
}

/// Hashes one string component: a label, property or tenant-property name in
/// a stored index name, and the property name and value hashed into index
/// keys. `index_name_component_hashes_are_frozen` pins it.
#[inline]
pub(crate) fn hash_index_component(value: &str) -> u64 {
    let mut hasher = component_hasher();
    value.hash(&mut hasher);
    hasher.finish()
}

/// Hashes the tenant value embedded in a stored tenant-scoped text or vector
/// index name. `index_name_component_hashes_are_frozen` pins every variant.
pub(crate) fn hash_property_value_component(value: &PropertyValue) -> u64 {
    let mut hasher = component_hasher();
    match value {
        PropertyValue::Null => {
            0u8.hash(&mut hasher);
        }
        PropertyValue::Bool(v) => {
            1u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::I64(v) => {
            2u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::DateTime(v) => {
            11u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::F64(v) => {
            3u8.hash(&mut hasher);
            v.to_bits().hash(&mut hasher);
        }
        PropertyValue::F32(v) => {
            4u8.hash(&mut hasher);
            v.to_bits().hash(&mut hasher);
        }
        PropertyValue::String(v) => {
            5u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::Bytes(v) => {
            6u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::I64Array(v) => {
            7u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::F64Array(v) => {
            8u8.hash(&mut hasher);
            for item in v {
                item.to_bits().hash(&mut hasher);
            }
        }
        PropertyValue::F32Array(v) => {
            9u8.hash(&mut hasher);
            for item in v {
                item.to_bits().hash(&mut hasher);
            }
        }
        PropertyValue::StringArray(v) => {
            10u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::Array(v) => {
            12u8.hash(&mut hasher);
            for item in v {
                hash_property_value_component(item).hash(&mut hasher);
            }
        }
        // Exactly the generic array of the same datetimes, the form such a
        // list had before it had its own variant, so its index names stay.
        PropertyValue::DateTimeArray(v) => {
            12u8.hash(&mut hasher);
            for item in v {
                hash_property_value_component(&PropertyValue::DateTime(*item)).hash(&mut hasher);
            }
        }
        PropertyValue::Object(v) => {
            13u8.hash(&mut hasher);
            for (key, item) in v {
                key.hash(&mut hasher);
                hash_property_value_component(item).hash(&mut hasher);
            }
        }
    }
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A tenant-scoped index name embeds the hash of its tenant value, so the
    /// hash of every value variant is stored. Also pins the hash of a label
    /// or property name inside those names.
    #[test]
    fn index_name_component_hashes_are_frozen() {
        assert_eq!(
            ["Document", "embedding", "tenant", ""].map(hash_index_component),
            [
                0x6eed_39d5_8ed1_b9e7,
                0xb37b_e1bb_84a8_5e61,
                0xb20d_60a5_85b6_7697,
                0x3040_6ea5_23c5_3def,
            ]
        );
        let values = [
            PropertyValue::Null,
            PropertyValue::Bool(true),
            PropertyValue::I64(-7),
            PropertyValue::DateTime(-7),
            PropertyValue::F64(1.5),
            PropertyValue::F32(1.5),
            PropertyValue::String("acme".to_string()),
            PropertyValue::Bytes(vec![0, 1, 255]),
            PropertyValue::I64Array(vec![-1, 7]),
            PropertyValue::F64Array(vec![-0.0, 1.5]),
            PropertyValue::F32Array(vec![-0.0, 1.5]),
            PropertyValue::StringArray(vec!["a".to_string(), "bc".to_string()]),
            PropertyValue::Array(vec![PropertyValue::Null, PropertyValue::I64(1)]),
            PropertyValue::DateTimeArray(vec![-1, 7]),
            PropertyValue::Object(
                [
                    ("a".to_string(), PropertyValue::Bool(false)),
                    ("b".to_string(), PropertyValue::String("x".to_string())),
                ]
                .into_iter()
                .collect(),
            ),
        ];
        assert_eq!(
            values
                .iter()
                .map(|value| format!("{:#018x}", hash_property_value_component(value)))
                .collect::<Vec<_>>(),
            [
                "0x68a914128e01e473",
                "0x4bf43d25556ce9c0",
                "0x06878f6ecb54071a",
                "0x15e8bdb344a6381a",
                "0xa113a0edeac85136",
                "0x3c7afadc0bb6fdd2",
                "0x2501cdcfce0da113",
                "0xb599ea15f0ec7159",
                "0x0bd976b47d93a1a6",
                "0xb1960e16d9ed781f",
                "0x53bf9ff5fb31a404",
                "0x85a298763dc73c2c",
                "0x233102745542f343",
                "0xf3c8965d0e9d4a35",
                "0x06213ebc90656e9f",
            ]
        );
    }

    #[test]
    fn property_value_hash_distinguishes_variant_types() {
        assert_ne!(
            hash_property_value_component(&PropertyValue::Bool(true)),
            hash_property_value_component(&PropertyValue::I64(1))
        );
        assert_ne!(
            hash_property_value_component(&PropertyValue::F64(1.0)),
            hash_property_value_component(&PropertyValue::F32(1.0))
        );
    }

    /// Tenant-scoped index names embed this hash. A typed datetime list names
    /// the same index as the generic array of datetimes it used to be stored as.
    #[test]
    fn property_value_hash_of_a_datetime_list_is_its_generic_array_hash() {
        assert_eq!(
            hash_property_value_component(&PropertyValue::DateTimeArray(vec![-1, 7])),
            hash_property_value_component(&PropertyValue::Array(vec![
                PropertyValue::DateTime(-1),
                PropertyValue::DateTime(7),
            ]))
        );
        assert_ne!(
            hash_property_value_component(&PropertyValue::DateTimeArray(vec![-1, 7])),
            hash_property_value_component(&PropertyValue::I64Array(vec![-1, 7]))
        );
    }
}
