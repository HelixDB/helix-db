//! Preflight the owned Cypher representation before allocating its containers.
//! Unsupported stored types (bytes) produce one dormant error, without
//! constructing a partial list/map or copying unobserved payloads along the
//! failing branch. A stored datetime becomes [`r::Value::DateTime`] with the
//! same epoch milliseconds, at any depth, and a stored datetime list a list of
//! them.
//!
//! The opposite direction, `to_property` and `properties`, validates
//! written Cypher values into stored properties.
use crate::cypher;
use crate::encoding::v2::values::property::{property_value::PropertyValue as P, Property};
use helix_planner::relational as r;
use helix_planner::relational::{category, detail};
use std::collections::BTreeMap;

#[cfg(test)]
mod tests;

#[derive(Clone, Copy)]
enum Rejection {
    StoredType,
    Nesting,
}
impl Rejection {
    fn description(self) -> (&'static str, &'static str, &'static str) {
        match self {
            Self::StoredType => (
                category::UNSUPPORTED_FEATURE,
                detail::STORED_VALUE_TYPE,
                "binary stored values are outside the MVP profile",
            ),
            Self::Nesting => (
                category::RESOURCE_LIMIT,
                detail::STORED_VALUE_NESTING_LIMIT,
                "stored property value exceeds the query value nesting limit",
            ),
        }
    }
}

pub(super) struct Conversion {
    value: P,
    bytes: Result<usize, Rejection>,
}
impl Conversion {
    pub(super) fn new(value: P) -> Self {
        let bytes = owned_bytes(&value, 0);
        Self { value, bytes }
    }
    pub(super) fn owned_bytes(&self) -> usize {
        self.bytes.unwrap_or_else(|error| {
            let (category, detail, message) = error.description();
            category.len() + detail.len() + message.len()
        })
    }
    pub(super) fn finish(self) -> r::Result<r::Value> {
        self.bytes.map_err(|error| {
            let (category, detail, message) = error.description();
            r::QueryError::runtime(category, detail, message)
        })?;
        Ok(convert(self.value))
    }
}

fn owned_bytes(value: &P, depth: usize) -> Result<usize, Rejection> {
    // Stored properties enter the same row-value domain as frontend literals.
    // Check before descending or allocating, while retaining dormant errors so
    // keys() and unobserved CASE branches do not force the property's value.
    if depth >= r::MAX_EXPRESSION_DEPTH {
        return Err(Rejection::Nesting);
    }
    let array_bytes = |len: usize| {
        if len > 0 && depth + 1 >= r::MAX_EXPRESSION_DEPTH {
            Err(Rejection::Nesting)
        } else {
            Ok(len.saturating_mul(size_of::<r::Value>()))
        }
    };
    Ok(match value {
        P::Null | P::Bool(_) | P::I64(_) | P::DateTime(_) | P::F64(_) | P::F32(_) => 0,
        P::String(value) => value.capacity(),
        P::I64Array(values) | P::DateTimeArray(values) => array_bytes(values.len())?,
        P::F64Array(values) => array_bytes(values.len())?,
        P::F32Array(values) => array_bytes(values.len())?,
        P::StringArray(values) => values
            .iter()
            .fold(array_bytes(values.len())?, |bytes, value| {
                bytes.saturating_add(value.capacity())
            }),
        P::Array(values) => values.iter().try_fold(
            values.len().saturating_mul(size_of::<r::Value>()),
            |bytes, value| Ok(bytes.saturating_add(owned_bytes(value, depth + 1)?)),
        )?,
        P::Object(values) => values.iter().try_fold(
            r::allocation::btree_bytes::<String, r::Value>(values.len()),
            |bytes, (key, value)| {
                Ok(bytes
                    .saturating_add(key.capacity())
                    .saturating_add(owned_bytes(value, depth + 1)?))
            },
        )?,
        P::Bytes(_) => return Err(Rejection::StoredType),
    })
}

fn convert(value: P) -> r::Value {
    match value {
        P::Null => r::Value::Null,
        P::Bool(value) => r::Value::Boolean(value),
        P::I64(value) => r::Value::Integer(value),
        P::DateTime(millis) => r::Value::DateTime(millis),
        P::F64(value) | P::F32(value) => r::Value::Float(value),
        P::String(value) => r::Value::String(value),
        P::Array(values) => r::Value::List(values.into_iter().map(convert).collect()),
        // Direct insertion avoids BTreeMap::from_iter's temporary sorted vector.
        // The preflight bounds insertion-grown map nodes and moved payloads.
        P::Object(values) => r::Value::Map(values.into_iter().fold(
            BTreeMap::new(),
            |mut output, (key, value)| {
                output.insert(key, convert(value));
                output
            },
        )),
        P::I64Array(values) => r::Value::List(values.into_iter().map(r::Value::Integer).collect()),
        P::DateTimeArray(values) => {
            r::Value::List(values.into_iter().map(r::Value::DateTime).collect())
        }
        P::F64Array(values) => r::Value::List(values.into_iter().map(r::Value::Float).collect()),
        P::F32Array(values) => r::Value::List(
            values
                .into_iter()
                .map(|value| r::Value::Float(f64::from(value)))
                .collect(),
        ),
        P::StringArray(values) => {
            r::Value::List(values.into_iter().map(r::Value::String).collect())
        }
        P::Bytes(_) => unreachable!("conversion preflight rejects unsupported subtrees"),
    }
}

pub(super) fn to_property(value: r::Value) -> cypher::Result<P> {
    const {
        assert!(size_of::<P>() <= size_of::<r::Value>());
    }
    Ok(match value {
        r::Value::Null => P::Null,
        r::Value::Boolean(b) => P::Bool(b),
        r::Value::Integer(i) => P::I64(i),
        r::Value::Float(f) => P::F64(f),
        r::Value::String(s) => P::String(s),
        r::Value::DateTime(millis) => P::DateTime(millis),
        r::Value::List(xs) => {
            if xs.iter().any(|v| {
                matches!(
                    v,
                    r::Value::Null
                        | r::Value::List(_)
                        | r::Value::Map(_)
                        | r::Value::Entity(_)
                        | r::Value::Path(_)
                )
            }) {
                return Err(property_type());
            }
            if xs
                .windows(2)
                .any(|p| std::mem::discriminant(&p[0]) != std::mem::discriminant(&p[1]))
            {
                return Err(property_type());
            }
            // Use the typed storage forms so equality-index maintenance accepts
            // homogeneous numeric, string and datetime lists. Generic arrays
            // remain readable, and boolean lists retain their existing storage
            // form.
            match xs.first() {
                None => P::I64Array(Vec::new()),
                Some(r::Value::Integer(_)) => P::I64Array(
                    xs.into_iter()
                        .map(|value| {
                            let r::Value::Integer(value) = value else {
                                unreachable!("validated homogeneous list")
                            };
                            value
                        })
                        .collect(),
                ),
                Some(r::Value::Float(_)) => P::F64Array(
                    xs.into_iter()
                        .map(|value| {
                            let r::Value::Float(value) = value else {
                                unreachable!("validated homogeneous list")
                            };
                            value
                        })
                        .collect(),
                ),
                Some(r::Value::String(_)) => P::StringArray(
                    xs.into_iter()
                        .map(|value| {
                            let r::Value::String(value) = value else {
                                unreachable!("validated homogeneous list")
                            };
                            value
                        })
                        .collect(),
                ),
                Some(r::Value::DateTime(_)) => P::DateTimeArray(
                    xs.into_iter()
                        .map(|value| {
                            let r::Value::DateTime(millis) = value else {
                                unreachable!("validated homogeneous list")
                            };
                            millis
                        })
                        .collect(),
                ),
                Some(r::Value::Boolean(_)) => {
                    // Exact capacity makes simultaneous source/destination
                    // admission independent of fallible-collect growth or
                    // compiler-specific in-place collection optimizations.
                    let mut values = Vec::with_capacity(xs.len());
                    for value in xs {
                        let r::Value::Boolean(value) = value else {
                            unreachable!("validated homogeneous list");
                        };
                        values.push(P::Bool(value));
                    }
                    P::Array(values)
                }
                Some(
                    r::Value::Null
                    | r::Value::List(_)
                    | r::Value::Map(_)
                    | r::Value::Entity(_)
                    | r::Value::Path(_),
                ) => unreachable!("validated scalar list"),
            }
        }
        r::Value::Map(_) | r::Value::Entity(_) | r::Value::Path(_) => return Err(property_type()),
    })
}
fn property_type() -> cypher::Error {
    r::QueryError::runtime(
        category::TYPE_ERROR,
        detail::INVALID_PROPERTY_TYPE,
        "stored properties must be scalars or homogeneous scalar lists",
    )
    .into()
}

pub(super) fn properties(values: BTreeMap<String, r::Value>) -> cypher::Result<Vec<Property>> {
    values
        .into_iter()
        .filter_map(|(name, value)| {
            if name.starts_with('$') || name.is_empty() {
                return Some(Err(r::QueryError::runtime(
                    category::UNSUPPORTED_FEATURE,
                    if name.is_empty() {
                        detail::EMPTY_PROPERTY_NAME
                    } else {
                        detail::RESERVED_PROPERTY_NAME
                    },
                    "property names must be nonempty and outside the reserved metadata namespace",
                )
                .into()));
            }
            (value != r::Value::Null)
                .then(|| to_property(value).map(|value| Property::new(name, value)))
        })
        .collect()
}
