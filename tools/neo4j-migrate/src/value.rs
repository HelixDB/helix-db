//! Converts Neo4j (Bolt) values into Helix property values.
//!
//! Mapping contract (documented in the README):
//!
//! | Neo4j | Helix |
//! |---|---|
//! | Integer, Float, String, Boolean | `i64`, `f64`, `string`, `bool` |
//! | DateTime (offset or zone id) | `date_time` (UTC epoch ms) |
//! | LocalDateTime | `date_time`, read as UTC |
//! | Date | `date_time` at UTC midnight |
//! | Time, LocalTime | ISO-8601 `string` |
//! | Duration | ISO-8601 `string` (months and days folded into seconds) |
//! | Point | `object {srid, x, y[, z]}` |
//! | ByteArray | `bytes` |
//! | List of floats that is a vector (see [`VectorPolicy`]) | `f32_array` |
//! | Other homogeneous lists | `i64_array`, `f64_array`, `string_array`, or `array` |
//!
//! Sub-millisecond precision of temporal values is dropped.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};
use helix_ast::prelude::PropertyValue;
use neo4rs::BoltType;

/// Why a Neo4j value has no Helix equivalent.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConvertError {
    #[error("property `{property}`: temporal value out of range")]
    TemporalOutOfRange { property: String },
    #[error("property `{property}`: graph structure values (nodes, paths) cannot be stored")]
    Structural { property: String },
}

/// Decides which float lists are embeddings and are stored as compact `f32_array`.
///
/// A list is a vector when its property is named in `properties` (any numeric
/// list, even integers), or when it holds only floats and has at least
/// `min_dims` elements.
///
/// ```
/// use helix_neo4j_migrate::value::VectorPolicy;
/// let policy = VectorPolicy::new(64, ["embedding".to_string()]);
/// assert!(policy.is_vector("embedding", 3, false));
/// assert!(policy.is_vector("other", 128, true));
/// assert!(!policy.is_vector("other", 8, true));
/// assert!(!policy.is_vector("other", 128, false));
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VectorPolicy {
    min_dims: usize,
    properties: BTreeSet<String>,
}

impl VectorPolicy {
    pub fn new(min_dims: usize, properties: impl IntoIterator<Item = String>) -> Self {
        Self {
            min_dims,
            properties: properties.into_iter().collect(),
        }
    }

    /// Add a property that is always a vector (e.g. one a Neo4j vector index covers).
    pub fn add_property(&mut self, property: String) {
        self.properties.insert(property);
    }

    pub fn is_vector(&self, property: &str, len: usize, all_floats: bool) -> bool {
        self.properties.contains(property)
            || (all_floats && self.min_dims > 0 && len >= self.min_dims)
    }
}

/// Convert one top-level property value.
pub fn convert(
    property: &str,
    value: &BoltType,
    vectors: &VectorPolicy,
) -> Result<PropertyValue, ConvertError> {
    match value {
        BoltType::List(list) => convert_list(property, &list.value, vectors),
        scalar => convert_scalar(property, scalar),
    }
}

/// Convert a whole property map, renaming reserved names.
pub fn convert_map<'a>(
    entries: impl IntoIterator<Item = (&'a str, &'a BoltType)>,
    vectors: &VectorPolicy,
) -> Result<BTreeMap<String, PropertyValue>, ConvertError> {
    entries
        .into_iter()
        .filter(|(_, value)| !matches!(value, BoltType::Null(_)))
        .map(|(name, value)| {
            Ok((
                crate::model::helix_property_name(name),
                convert(name, value, vectors)?,
            ))
        })
        .collect()
}

fn convert_list(
    property: &str,
    items: &[BoltType],
    vectors: &VectorPolicy,
) -> Result<PropertyValue, ConvertError> {
    let all_floats = !items.is_empty() && items.iter().all(|v| matches!(v, BoltType::Float(_)));
    let all_numeric = items
        .iter()
        .all(|v| matches!(v, BoltType::Float(_) | BoltType::Integer(_)));
    if all_numeric && vectors.is_vector(property, items.len(), all_floats) {
        // Embeddings are f32 at the source of truth; f64 here is Bolt's wire width.
        return Ok(PropertyValue::F32Array(
            items
                .iter()
                .filter_map(|v| match v {
                    BoltType::Float(f) => Some(f.value as f32),
                    BoltType::Integer(i) => Some(i.value as f32),
                    _ => None,
                })
                .collect(),
        ));
    }
    if items.is_empty() {
        return Ok(PropertyValue::Array(Vec::new()));
    }
    if all_floats {
        return Ok(PropertyValue::F64Array(
            items
                .iter()
                .filter_map(|v| match v {
                    BoltType::Float(f) => Some(f.value),
                    _ => None,
                })
                .collect(),
        ));
    }
    if items.iter().all(|v| matches!(v, BoltType::Integer(_))) {
        return Ok(PropertyValue::I64Array(
            items
                .iter()
                .filter_map(|v| match v {
                    BoltType::Integer(i) => Some(i.value),
                    _ => None,
                })
                .collect(),
        ));
    }
    if items.iter().all(|v| matches!(v, BoltType::String(_))) {
        return Ok(PropertyValue::StringArray(
            items
                .iter()
                .filter_map(|v| match v {
                    BoltType::String(s) => Some(s.value.clone()),
                    _ => None,
                })
                .collect(),
        ));
    }
    items
        .iter()
        .map(|item| convert(property, item, vectors))
        .collect::<Result<Vec<_>, _>>()
        .map(PropertyValue::Array)
}

fn convert_scalar(property: &str, value: &BoltType) -> Result<PropertyValue, ConvertError> {
    let out_of_range = || ConvertError::TemporalOutOfRange {
        property: property.to_string(),
    };
    Ok(match value {
        BoltType::Null(_) => PropertyValue::Null,
        BoltType::Boolean(b) => PropertyValue::Bool(b.value),
        BoltType::Integer(i) => PropertyValue::I64(i.value),
        BoltType::Float(f) => PropertyValue::F64(f.value),
        BoltType::String(s) => PropertyValue::String(s.value.clone()),
        BoltType::Bytes(b) => PropertyValue::Bytes(b.value.to_vec()),
        BoltType::DateTime(dt) => PropertyValue::DateTime(
            DateTime::<FixedOffset>::try_from(dt)
                .map_err(|_| out_of_range())?
                .timestamp_millis(),
        ),
        BoltType::DateTimeZoneId(dt) => PropertyValue::DateTime(
            DateTime::<FixedOffset>::try_from(dt)
                .map_err(|_| out_of_range())?
                .timestamp_millis(),
        ),
        BoltType::LocalDateTime(dt) => PropertyValue::DateTime(
            NaiveDateTime::try_from(dt)
                .map_err(|_| out_of_range())?
                .and_utc()
                .timestamp_millis(),
        ),
        BoltType::Date(d) => PropertyValue::DateTime(
            NaiveDate::try_from(d)
                .map_err(|_| out_of_range())?
                .and_hms_opt(0, 0, 0)
                .ok_or_else(out_of_range)?
                .and_utc()
                .timestamp_millis(),
        ),
        BoltType::Time(t) => {
            let (time, offset): (NaiveTime, FixedOffset) = t.into();
            PropertyValue::String(format!("{}{}", time.format("%H:%M:%S%.f"), offset))
        }
        BoltType::LocalTime(t) => {
            let time: NaiveTime = t.into();
            PropertyValue::String(time.format("%H:%M:%S%.f").to_string())
        }
        BoltType::Duration(d) => {
            let duration: std::time::Duration = d.clone().into();
            PropertyValue::String(format!(
                "PT{}.{:09}S",
                duration.as_secs(),
                duration.subsec_nanos()
            ))
        }
        BoltType::Point2D(p) => PropertyValue::object([
            ("srid", PropertyValue::I64(p.sr_id.value)),
            ("x", PropertyValue::F64(p.x.value)),
            ("y", PropertyValue::F64(p.y.value)),
        ]),
        BoltType::Point3D(p) => PropertyValue::object([
            ("srid", PropertyValue::I64(p.sr_id.value)),
            ("x", PropertyValue::F64(p.x.value)),
            ("y", PropertyValue::F64(p.y.value)),
            ("z", PropertyValue::F64(p.z.value)),
        ]),
        BoltType::Map(map) => PropertyValue::Object(
            map.value
                .iter()
                .map(|(k, v)| {
                    convert(property, v, &VectorPolicy::default()).map(|v| (k.value.clone(), v))
                })
                .collect::<Result<_, _>>()?,
        ),
        BoltType::List(list) => convert_list(property, &list.value, &VectorPolicy::default())?,
        BoltType::Node(_)
        | BoltType::Relation(_)
        | BoltType::UnboundedRelation(_)
        | BoltType::Path(_) => {
            return Err(ConvertError::Structural {
                property: property.to_string(),
            });
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{NaiveDate, TimeZone, Utc};
    use neo4rs::{BoltFloat, BoltInteger, BoltList, BoltString};

    fn list(items: Vec<BoltType>) -> BoltType {
        BoltType::List(BoltList { value: items })
    }
    fn f(v: f64) -> BoltType {
        BoltType::Float(BoltFloat::new(v))
    }
    fn i(v: i64) -> BoltType {
        BoltType::Integer(BoltInteger::new(v))
    }
    fn s(v: &str) -> BoltType {
        BoltType::String(BoltString::new(v))
    }

    #[test]
    fn scalars_map_one_to_one() {
        let none = VectorPolicy::default();
        assert_eq!(convert("a", &i(-7), &none), Ok(PropertyValue::I64(-7)));
        assert_eq!(convert("a", &f(1.5), &none), Ok(PropertyValue::F64(1.5)));
        assert_eq!(
            convert("a", &s("x"), &none),
            Ok(PropertyValue::String("x".into()))
        );
        assert_eq!(
            convert(
                "a",
                &BoltType::Boolean(neo4rs::BoltBoolean::new(true)),
                &none
            ),
            Ok(PropertyValue::Bool(true))
        );
    }

    #[test]
    fn long_float_lists_become_f32_vectors() {
        let policy = VectorPolicy::new(4, []);
        let v = list(vec![f(0.25), f(-0.5), f(1.0), f(0.0)]);
        assert_eq!(
            convert("emb", &v, &policy),
            Ok(PropertyValue::F32Array(vec![0.25, -0.5, 1.0, 0.0]))
        );
        let short = list(vec![f(0.25), f(-0.5)]);
        assert_eq!(
            convert("emb", &short, &policy),
            Ok(PropertyValue::F64Array(vec![0.25, -0.5]))
        );
    }

    #[test]
    fn named_vector_properties_accept_integer_elements() {
        let policy = VectorPolicy::new(0, ["emb".to_string()]);
        let v = list(vec![f(0.5), i(0), i(1)]);
        assert_eq!(
            convert("emb", &v, &policy),
            Ok(PropertyValue::F32Array(vec![0.5, 0.0, 1.0]))
        );
    }

    #[test]
    fn disabled_auto_detection_keeps_f64() {
        let policy = VectorPolicy::new(0, []);
        let v = list((0..512).map(|n| f(n as f64)).collect());
        assert!(matches!(
            convert("emb", &v, &policy),
            Ok(PropertyValue::F64Array(_))
        ));
    }

    #[test]
    fn homogeneous_lists_keep_typed_arrays() {
        let none = VectorPolicy::default();
        assert_eq!(
            convert("a", &list(vec![i(1), i(2)]), &none),
            Ok(PropertyValue::I64Array(vec![1, 2]))
        );
        assert_eq!(
            convert("a", &list(vec![s("x"), s("y")]), &none),
            Ok(PropertyValue::StringArray(vec!["x".into(), "y".into()]))
        );
        assert_eq!(
            convert("a", &list(vec![]), &none),
            Ok(PropertyValue::Array(vec![]))
        );
    }

    #[test]
    fn temporal_values_become_epoch_millis() {
        let none = VectorPolicy::default();
        let date = NaiveDate::from_ymd_opt(2020, 2, 29).unwrap();
        assert_eq!(
            convert("d", &BoltType::Date(date.into()), &none),
            Ok(PropertyValue::DateTime(
                Utc.with_ymd_and_hms(2020, 2, 29, 0, 0, 0)
                    .unwrap()
                    .timestamp_millis()
            ))
        );
        let local = date.and_hms_milli_opt(13, 14, 15, 123).unwrap();
        assert_eq!(
            convert("d", &BoltType::LocalDateTime(local.into()), &none),
            Ok(PropertyValue::DateTime(local.and_utc().timestamp_millis()))
        );
        let offset = FixedOffset::east_opt(2 * 3600).unwrap();
        let zoned = offset.from_local_datetime(&local).unwrap();
        assert_eq!(
            convert("d", &BoltType::DateTime(zoned.into()), &none),
            Ok(PropertyValue::DateTime(zoned.timestamp_millis()))
        );
    }

    #[test]
    fn nulls_are_dropped_and_reserved_names_renamed() {
        let none = VectorPolicy::default();
        let null = BoltType::Null(neo4rs::BoltNull);
        let one = i(1);
        let map = convert_map([("$x", &one), ("gone", &null)], &none).unwrap();
        assert_eq!(map.len(), 1);
        assert_eq!(map.get("_$x"), Some(&PropertyValue::I64(1)));
    }

    #[test]
    fn points_become_objects() {
        let none = VectorPolicy::default();
        let p = BoltType::Point2D(neo4rs::BoltPoint2D {
            sr_id: BoltInteger::new(4326),
            x: BoltFloat::new(1.0),
            y: BoltFloat::new(2.0),
        });
        let PropertyValue::Object(obj) = convert("p", &p, &none).unwrap() else {
            panic!("point must convert to an object");
        };
        assert_eq!(obj.get("srid"), Some(&PropertyValue::I64(4326)));
    }
}
