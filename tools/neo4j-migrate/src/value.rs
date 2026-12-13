//! Converts Neo4j (Bolt) values into Helix property values.
//!
//! Mapping contract (documented in the README):
//!
//! | Neo4j | Helix |
//! |---|---|
//! | Integer, Float, String, Boolean | `i64`, `f64`, `string`, `bool` |
//! | Float NaN / Infinity / -Infinity | `string` `"NaN"`, `"Infinity"`, `"-Infinity"` (JSON has no such numbers) |
//! | DateTime (offset or zone id) | `date_time` (UTC epoch ms) |
//! | LocalDateTime | `date_time`, read as UTC |
//! | Date | `date_time` at UTC midnight |
//! | Time, LocalTime | ISO-8601 `string` |
//! | Duration | ISO-8601 `string` of total seconds (months count as 2,629,800 s, days as 86,400 s) |
//! | Point | `object {srid, x, y[, z]}` |
//! | ByteArray | `bytes` |
//! | List of finite floats that is a vector (see [`VectorPolicy`]) | `f32_array` |
//! | Other homogeneous lists | `i64_array`, `f64_array`, `string_array`, or `array` |
//!
//! Sub-millisecond precision of temporal values is dropped.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};
use helix_ast::prelude::PropertyValue;
use neo4rs::BoltType;
use serde::de::IntoDeserializer;
use serde::Deserialize;

use crate::model::{NEO4J_ID, NEO4J_LABELS};

/// Why a Neo4j value has no Helix equivalent.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConvertError {
    #[error("property `{property}`: temporal value out of range")]
    TemporalOutOfRange { property: String },
    #[error("property `{property}`: graph structure values (nodes, paths) cannot be stored")]
    Structural { property: String },
    #[error(
        "property `{property}` collides with a name the migrator reserves; rename it in Neo4j first"
    )]
    ReservedName { property: String },
}

/// Decides which float lists are embeddings, stored as compact `f32_array`.
///
/// A list is a vector when it holds only finite numbers that fit in f32, and
/// either its `(label, property)` is forced (e.g. covered by a Neo4j vector
/// index) or it holds only floats and has at least `min_dims` elements.
/// Relationship properties pass no labels, so only the length rule applies.
///
/// ```
/// use helix_neo4j_migrate::value::VectorPolicy;
/// let mut policy = VectorPolicy::new(64);
/// policy.force("Doc".into(), "embedding".into());
/// let doc = ["Doc".to_string()];
/// assert!(policy.is_vector(&doc, "embedding", 3, false));
/// assert!(!policy.is_vector(&["Other".to_string()], "embedding", 3, false));
/// assert!(policy.is_vector(&[], "other", 128, true));
/// assert!(!policy.is_vector(&[], "other", 8, true));
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct VectorPolicy {
    min_dims: usize,
    forced: BTreeSet<(String, String)>,
}

impl VectorPolicy {
    pub fn new(min_dims: usize) -> Self {
        Self {
            min_dims,
            forced: BTreeSet::new(),
        }
    }

    /// Always treat `property` of nodes labelled `label` as a vector.
    pub fn force(&mut self, label: String, property: String) {
        self.forced.insert((label, property));
    }

    pub fn is_vector(
        &self,
        labels: &[String],
        property: &str,
        len: usize,
        all_floats: bool,
    ) -> bool {
        let forced = labels
            .iter()
            .any(|label| self.forced.contains(&(label.clone(), property.to_string())));
        forced || (all_floats && self.min_dims > 0 && len >= self.min_dims)
    }
}

/// Convert one property map, rejecting names the migrator reserves.
/// `labels` are the node's labels (empty for relationships).
pub fn convert_map<'a>(
    labels: &[String],
    entries: impl IntoIterator<Item = (&'a str, &'a BoltType)>,
    vectors: &VectorPolicy,
) -> Result<BTreeMap<String, PropertyValue>, ConvertError> {
    entries
        .into_iter()
        .filter(|(_, value)| !matches!(value, BoltType::Null(_)))
        .map(|(name, value)| {
            let helix_name = crate::model::helix_property_name(name);
            if helix_name == NEO4J_ID || helix_name == NEO4J_LABELS || name.starts_with("_$") {
                return Err(ConvertError::ReservedName {
                    property: name.to_string(),
                });
            }
            Ok((helix_name, convert(labels, name, value, vectors)?))
        })
        .collect()
}

/// Convert one top-level property value.
pub fn convert(
    labels: &[String],
    property: &str,
    value: &BoltType,
    vectors: &VectorPolicy,
) -> Result<PropertyValue, ConvertError> {
    let BoltType::List(list) = value else {
        return convert_scalar(property, value);
    };
    convert_list(labels, property, &list.value, vectors)
}

fn number(value: &BoltType) -> Option<f64> {
    if let BoltType::Float(f) = value {
        return Some(f.value);
    }
    let BoltType::Integer(i) = value else {
        return None;
    };
    Some(i.value as f64)
}

fn float(value: f64) -> PropertyValue {
    match value {
        v if v.is_finite() => PropertyValue::F64(v),
        v if v.is_nan() => PropertyValue::String("NaN".into()),
        v if v > 0.0 => PropertyValue::String("Infinity".into()),
        _ => PropertyValue::String("-Infinity".into()),
    }
}

fn convert_list(
    labels: &[String],
    property: &str,
    items: &[BoltType],
    vectors: &VectorPolicy,
) -> Result<PropertyValue, ConvertError> {
    let all_floats = !items.is_empty() && items.iter().all(|v| matches!(v, BoltType::Float(_)));
    let numbers: Option<Vec<f64>> = items.iter().map(number).collect();
    let fits_f32 = |n: &[f64]| {
        n.iter()
            .all(|x| x.is_finite() && x.abs() <= f32::MAX as f64)
    };
    if let Some(numbers) = &numbers
        && fits_f32(numbers)
        && vectors.is_vector(labels, property, items.len(), all_floats)
    {
        // Embeddings are f32 at the source of truth; f64 is Bolt's wire width.
        return Ok(PropertyValue::F32Array(
            numbers.iter().map(|x| *x as f32).collect(),
        ));
    }
    if items.is_empty() {
        return Ok(PropertyValue::Array(Vec::new()));
    }
    if all_floats && let Some(numbers) = numbers.filter(|n| n.iter().all(|x| x.is_finite())) {
        return Ok(PropertyValue::F64Array(numbers));
    }
    if items.iter().all(|v| matches!(v, BoltType::Integer(_))) {
        return Ok(PropertyValue::I64Array(
            items
                .iter()
                .filter_map(|v| {
                    let BoltType::Integer(i) = v else {
                        return None;
                    };
                    Some(i.value)
                })
                .collect(),
        ));
    }
    if items.iter().all(|v| matches!(v, BoltType::String(_))) {
        return Ok(PropertyValue::StringArray(
            items
                .iter()
                .filter_map(|v| {
                    let BoltType::String(s) = v else {
                        return None;
                    };
                    Some(s.value.clone())
                })
                .collect(),
        ));
    }
    items
        .iter()
        .map(|item| convert(&[], property, item, &VectorPolicy::default()))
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
        BoltType::Float(f) => float(f.value),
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
        BoltType::Duration(_) => {
            // neo4rs exposes a duration as signed (total seconds, nanoseconds).
            let (seconds, nanos) =
                <(i64, i64)>::deserialize(value.into_deserializer()).map_err(|_| out_of_range())?;
            let total = i128::from(seconds) * 1_000_000_000 + i128::from(nanos);
            let sign = if total < 0 { "-" } else { "" };
            let total = total.unsigned_abs();
            PropertyValue::String(format!(
                "{sign}PT{}.{:09}S",
                total / 1_000_000_000,
                total % 1_000_000_000
            ))
        }
        BoltType::Point2D(p) => PropertyValue::object([
            ("srid", PropertyValue::I64(p.sr_id.value)),
            ("x", float(p.x.value)),
            ("y", float(p.y.value)),
        ]),
        BoltType::Point3D(p) => PropertyValue::object([
            ("srid", PropertyValue::I64(p.sr_id.value)),
            ("x", float(p.x.value)),
            ("y", float(p.y.value)),
            ("z", float(p.z.value)),
        ]),
        BoltType::Map(map) => PropertyValue::Object(
            map.value
                .iter()
                .map(|(k, v)| {
                    convert(&[], property, v, &VectorPolicy::default())
                        .map(|v| (k.value.clone(), v))
                })
                .collect::<Result<_, _>>()?,
        ),
        BoltType::List(list) => convert_list(&[], property, &list.value, &VectorPolicy::default())?,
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
    fn conv(value: &BoltType, policy: &VectorPolicy) -> Result<PropertyValue, ConvertError> {
        convert(&[], "p", value, policy)
    }

    #[test]
    fn scalars_map_one_to_one() {
        let none = VectorPolicy::default();
        assert_eq!(conv(&i(-7), &none), Ok(PropertyValue::I64(-7)));
        assert_eq!(conv(&f(1.5), &none), Ok(PropertyValue::F64(1.5)));
        assert_eq!(conv(&s("x"), &none), Ok(PropertyValue::String("x".into())));
        assert_eq!(
            conv(&BoltType::Boolean(neo4rs::BoltBoolean::new(true)), &none),
            Ok(PropertyValue::Bool(true))
        );
    }

    #[test]
    fn non_finite_floats_become_strings() {
        let none = VectorPolicy::default();
        assert_eq!(
            conv(&f(f64::NAN), &none),
            Ok(PropertyValue::String("NaN".into()))
        );
        assert_eq!(
            conv(&f(f64::INFINITY), &none),
            Ok(PropertyValue::String("Infinity".into()))
        );
        assert_eq!(
            conv(&f(f64::NEG_INFINITY), &none),
            Ok(PropertyValue::String("-Infinity".into()))
        );
        let policy = VectorPolicy::new(2);
        assert_eq!(
            conv(&list(vec![f(1.0), f(f64::NAN)]), &policy),
            Ok(PropertyValue::Array(vec![
                PropertyValue::F64(1.0),
                PropertyValue::String("NaN".into())
            ]))
        );
    }

    #[test]
    fn long_float_lists_become_f32_vectors() {
        let policy = VectorPolicy::new(4);
        let v = list(vec![f(0.25), f(-0.5), f(1.0), f(0.0)]);
        assert_eq!(
            conv(&v, &policy),
            Ok(PropertyValue::F32Array(vec![0.25, -0.5, 1.0, 0.0]))
        );
        let short = list(vec![f(0.25), f(-0.5)]);
        assert_eq!(
            conv(&short, &policy),
            Ok(PropertyValue::F64Array(vec![0.25, -0.5]))
        );
    }

    #[test]
    fn floats_beyond_f32_stay_f64() {
        let policy = VectorPolicy::new(2);
        let v = list(vec![f(1e300), f(1.0)]);
        assert_eq!(
            conv(&v, &policy),
            Ok(PropertyValue::F64Array(vec![1e300, 1.0]))
        );
    }

    #[test]
    fn forced_vectors_apply_only_to_their_label() {
        let mut policy = VectorPolicy::new(0);
        policy.force("Doc".into(), "emb".into());
        let v = list(vec![f(0.5), i(0), i(1)]);
        assert_eq!(
            convert(&["Doc".to_string()], "emb", &v, &policy),
            Ok(PropertyValue::F32Array(vec![0.5, 0.0, 1.0]))
        );
        let ints = list(vec![i(7), i(8)]);
        assert_eq!(
            convert(&["Other".to_string()], "emb", &ints, &policy),
            Ok(PropertyValue::I64Array(vec![7, 8]))
        );
    }

    #[test]
    fn disabled_auto_detection_keeps_f64() {
        let policy = VectorPolicy::new(0);
        let v = list((0..512).map(|n| f(n as f64)).collect());
        assert!(matches!(conv(&v, &policy), Ok(PropertyValue::F64Array(_))));
    }

    #[test]
    fn homogeneous_lists_keep_typed_arrays() {
        let none = VectorPolicy::default();
        assert_eq!(
            conv(&list(vec![i(1), i(2)]), &none),
            Ok(PropertyValue::I64Array(vec![1, 2]))
        );
        assert_eq!(
            conv(&list(vec![s("x"), s("y")]), &none),
            Ok(PropertyValue::StringArray(vec!["x".into(), "y".into()]))
        );
        assert_eq!(conv(&list(vec![]), &none), Ok(PropertyValue::Array(vec![])));
    }

    #[test]
    fn temporal_values_become_epoch_millis() {
        let none = VectorPolicy::default();
        let date = NaiveDate::from_ymd_opt(2020, 2, 29).unwrap();
        assert_eq!(
            conv(&BoltType::Date(date.into()), &none),
            Ok(PropertyValue::DateTime(
                Utc.with_ymd_and_hms(2020, 2, 29, 0, 0, 0)
                    .unwrap()
                    .timestamp_millis()
            ))
        );
        let local = date.and_hms_milli_opt(13, 14, 15, 123).unwrap();
        assert_eq!(
            conv(&BoltType::LocalDateTime(local.into()), &none),
            Ok(PropertyValue::DateTime(local.and_utc().timestamp_millis()))
        );
        let offset = FixedOffset::east_opt(2 * 3600).unwrap();
        let zoned = offset.from_local_datetime(&local).unwrap();
        assert_eq!(
            conv(&BoltType::DateTime(zoned.into()), &none),
            Ok(PropertyValue::DateTime(zoned.timestamp_millis()))
        );
    }

    #[test]
    fn durations_keep_their_sign() {
        let none = VectorPolicy::default();
        let d = |m: i64, d: i64, s: i64, n: i64| {
            BoltType::Duration(neo4rs::BoltDuration::new(
                m.into(),
                d.into(),
                s.into(),
                n.into(),
            ))
        };
        assert_eq!(
            conv(&d(0, 1, 30, 5), &none),
            Ok(PropertyValue::String("PT86430.000000005S".into()))
        );
        assert_eq!(
            conv(&d(0, 0, -90, 0), &none),
            Ok(PropertyValue::String("-PT90.000000000S".into()))
        );
    }

    #[test]
    fn nulls_are_dropped_and_reserved_names_rejected() {
        let none = VectorPolicy::default();
        let null = BoltType::Null(neo4rs::BoltNull);
        let one = i(1);
        let map = convert_map(&[], [("$x", &one), ("gone", &null)], &none).unwrap();
        assert_eq!(map.len(), 1);
        assert_eq!(map.get("_$x"), Some(&PropertyValue::I64(1)));
        for reserved in [NEO4J_ID, NEO4J_LABELS, "_$x"] {
            assert!(matches!(
                convert_map(&[], [(reserved, &one)], &none),
                Err(ConvertError::ReservedName { .. })
            ));
        }
    }

    #[test]
    fn points_become_objects() {
        let none = VectorPolicy::default();
        let p = BoltType::Point2D(neo4rs::BoltPoint2D {
            sr_id: BoltInteger::new(4326),
            x: BoltFloat::new(1.0),
            y: BoltFloat::new(2.0),
        });
        let PropertyValue::Object(obj) = conv(&p, &none).unwrap() else {
            panic!("point must convert to an object");
        };
        assert_eq!(obj.get("srid"), Some(&PropertyValue::I64(4326)));
    }
}
