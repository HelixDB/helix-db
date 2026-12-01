//! One-pass serializer behind [`super::CanonicalQuery::from_telemetry_serializable`].
//!
//! [`Redactor`] builds the same [`Value`] as [`serde_json::to_value`], except
//! that a one-key object whose key names a property value kind becomes
//! `{"redacted_property_value": "<kind>"}`. An enum variant with such a name
//! is replaced before its payload is visited, so a literal costs the same
//! whatever its size: a 1536-float embedding is never read.
//!
//! Contract: for every input that `serde_json::to_value` accepts, the result
//! equals `serde_json::to_value` followed by replacing every such one-key
//! object, outermost first, with every object's keys sorted whatever
//! `serde_json` features the build enables. An enum-variant literal whose
//! payload `serde_json` would reject is redacted instead of failing; a
//! map-built one is serialized first, so it fails as before. A struct
//! `serde_json` encodes through a private token (`RawValue`, or `Number`
//! under `arbitrary_precision`) is an error, so raw JSON text can never reach
//! telemetry unredacted; query ASTs contain neither.

use std::collections::BTreeMap;

use serde::ser::{self, Serializer as _};
use serde::Serialize;
use serde_json::{Map, Value};

/// The snake_case names of the `helix_ast::value::PropertyValue` variants
/// that carry a literal. `null` carries nothing and serializes as a string.
/// A test matches every variant exhaustively against this list.
const REDACTED_KINDS: [&str; 13] = [
    "bool",
    "i64",
    "date_time",
    "f64",
    "f32",
    "string",
    "bytes",
    "i64_array",
    "f64_array",
    "f32_array",
    "string_array",
    "array",
    "object",
];

/// What a one-key object keyed `kind` becomes, when `kind` names a literal.
fn redaction(kind: &str) -> Option<Value> {
    REDACTED_KINDS.contains(&kind).then(|| {
        Value::Object(Map::from_iter([(
            "redacted_property_value".to_owned(),
            Value::String(kind.to_owned()),
        )]))
    })
}

/// Serializes into a redacted [`Value`]. Scalars go through
/// [`serde_json::value::Serializer`] so numbers and strings match it exactly.
pub(super) struct Redactor;

macro_rules! scalars {
    ($($method:ident($ty:ty)),* $(,)?) => {
        $(
            fn $method(self, value: $ty) -> Result<Value, serde_json::Error> {
                serde_json::value::Serializer.$method(value)
            }
        )*
    };
}

impl ser::Serializer for Redactor {
    type Ok = Value;
    type Error = serde_json::Error;
    type SerializeSeq = Seq;
    type SerializeTuple = Seq;
    type SerializeTupleStruct = Seq;
    type SerializeTupleVariant = Variant<Seq>;
    type SerializeMap = Object;
    type SerializeStruct = Object;
    type SerializeStructVariant = Variant<Object>;

    scalars!(
        serialize_bool(bool),
        serialize_i8(i8),
        serialize_i16(i16),
        serialize_i32(i32),
        serialize_i64(i64),
        serialize_i128(i128),
        serialize_u8(u8),
        serialize_u16(u16),
        serialize_u32(u32),
        serialize_u64(u64),
        serialize_u128(u128),
        serialize_f32(f32),
        serialize_f64(f64),
        serialize_char(char),
        serialize_str(&str),
        serialize_bytes(&[u8]),
    );

    fn serialize_none(self) -> Result<Value, serde_json::Error> {
        Ok(Value::Null)
    }

    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Value, serde_json::Error> {
        value.serialize(self)
    }

    fn serialize_unit(self) -> Result<Value, serde_json::Error> {
        Ok(Value::Null)
    }

    fn serialize_unit_struct(self, _name: &'static str) -> Result<Value, serde_json::Error> {
        Ok(Value::Null)
    }

    fn serialize_unit_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
    ) -> Result<Value, serde_json::Error> {
        Ok(Value::String(variant.to_owned()))
    }

    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        value: &T,
    ) -> Result<Value, serde_json::Error> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Value, serde_json::Error> {
        match redaction(variant) {
            Some(redacted) => Ok(redacted),
            None => Ok(Value::Object(Map::from_iter([(
                variant.to_owned(),
                value.serialize(self)?,
            )]))),
        }
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Seq, serde_json::Error> {
        Ok(Seq(Vec::with_capacity(len.unwrap_or(0))))
    }

    fn serialize_tuple(self, len: usize) -> Result<Seq, serde_json::Error> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_struct(
        self,
        _name: &'static str,
        len: usize,
    ) -> Result<Seq, serde_json::Error> {
        self.serialize_seq(Some(len))
    }

    fn serialize_tuple_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Variant<Seq>, serde_json::Error> {
        match redaction(variant) {
            Some(redacted) => Ok(Variant::Redacted(redacted)),
            None => Ok(Variant::Kept(variant, Seq(Vec::with_capacity(len)))),
        }
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<Object, serde_json::Error> {
        Ok(Object::default())
    }

    fn serialize_struct(self, name: &'static str, len: usize) -> Result<Object, serde_json::Error> {
        if name.starts_with("$serde_json::private::") {
            return Err(ser::Error::custom(format_args!(
                "{name} is not a query AST value"
            )));
        }
        self.serialize_map(Some(len))
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<Variant<Object>, serde_json::Error> {
        match redaction(variant) {
            Some(redacted) => Ok(Variant::Redacted(redacted)),
            None => Ok(Variant::Kept(variant, Object::default())),
        }
    }
}

/// A sequence, tuple, or tuple struct being built.
pub(super) struct Seq(Vec<Value>);

impl ser::SerializeSeq for Seq {
    type Ok = Value;
    type Error = serde_json::Error;

    fn serialize_element<T: ?Sized + Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), serde_json::Error> {
        self.0.push(value.serialize(Redactor)?);
        Ok(())
    }

    fn end(self) -> Result<Value, serde_json::Error> {
        Ok(Value::Array(self.0))
    }
}

impl ser::SerializeTuple for Seq {
    type Ok = Value;
    type Error = serde_json::Error;

    fn serialize_element<T: ?Sized + Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), serde_json::Error> {
        ser::SerializeSeq::serialize_element(self, value)
    }

    fn end(self) -> Result<Value, serde_json::Error> {
        ser::SerializeSeq::end(self)
    }
}

impl ser::SerializeTupleStruct for Seq {
    type Ok = Value;
    type Error = serde_json::Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), serde_json::Error> {
        ser::SerializeSeq::serialize_element(self, value)
    }

    fn end(self) -> Result<Value, serde_json::Error> {
        ser::SerializeSeq::end(self)
    }
}

/// A map or struct being built. It is redacted at [`ser::SerializeMap::end`]
/// when it ends up with one key that names a literal, however it was built.
/// Entries are kept in a `BTreeMap` so the result's keys are sorted even
/// when `serde_json`'s `preserve_order` feature makes `Map` keep insertion
/// order.
#[derive(Default)]
pub(super) struct Object {
    entries: BTreeMap<String, Value>,
    next_key: Option<String>,
}

impl ser::SerializeMap for Object {
    type Ok = Value;
    type Error = serde_json::Error;

    /// Converts the key exactly as `serde_json` does (strings, integers,
    /// bools, chars, unit variants, and finite floats; anything else is an
    /// error). Its key serializer is private, so a one-entry map reaches it.
    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), serde_json::Error> {
        let mut probe = serde_json::value::Serializer.serialize_map(Some(1))?;
        probe.serialize_entry(key, &())?;
        let Value::Object(probe) = probe.end()? else {
            unreachable!("serde_json serializes a map as an object")
        };
        self.next_key = probe.into_iter().next().map(|(key, _)| key);
        Ok(())
    }

    fn serialize_value<T: ?Sized + Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), serde_json::Error> {
        let key = self
            .next_key
            .take()
            .expect("serialize_value called before serialize_key");
        self.entries.insert(key, value.serialize(Redactor)?);
        Ok(())
    }

    fn end(self) -> Result<Value, serde_json::Error> {
        let redacted = match self.entries.len() {
            1 => self
                .entries
                .keys()
                .next()
                .and_then(|key| redaction(key.as_str())),
            _ => None,
        };
        Ok(redacted.unwrap_or_else(|| Value::Object(Map::from_iter(self.entries))))
    }
}

impl ser::SerializeStruct for Object {
    type Ok = Value;
    type Error = serde_json::Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), serde_json::Error> {
        self.entries
            .insert(key.to_owned(), value.serialize(Redactor)?);
        Ok(())
    }

    fn end(self) -> Result<Value, serde_json::Error> {
        ser::SerializeMap::end(self)
    }
}

/// A tuple or struct variant: already redacted from its name, so its fields
/// are skipped, or kept as `{variant: contents}`.
pub(super) enum Variant<T> {
    Redacted(Value),
    Kept(&'static str, T),
}

impl ser::SerializeTupleVariant for Variant<Seq> {
    type Ok = Value;
    type Error = serde_json::Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        value: &T,
    ) -> Result<(), serde_json::Error> {
        match self {
            Self::Redacted(_) => Ok(()),
            Self::Kept(_, seq) => ser::SerializeSeq::serialize_element(seq, value),
        }
    }

    fn end(self) -> Result<Value, serde_json::Error> {
        match self {
            Self::Redacted(redacted) => Ok(redacted),
            Self::Kept(variant, seq) => Ok(Value::Object(Map::from_iter([(
                variant.to_owned(),
                ser::SerializeSeq::end(seq)?,
            )]))),
        }
    }
}

impl ser::SerializeStructVariant for Variant<Object> {
    type Ok = Value;
    type Error = serde_json::Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), serde_json::Error> {
        match self {
            Self::Redacted(_) => Ok(()),
            Self::Kept(_, object) => ser::SerializeStruct::serialize_field(object, key, value),
        }
    }

    fn end(self) -> Result<Value, serde_json::Error> {
        match self {
            Self::Redacted(redacted) => Ok(redacted),
            Self::Kept(variant, object) => Ok(Value::Object(Map::from_iter([(
                variant.to_owned(),
                ser::SerializeMap::end(object)?,
            )]))),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashMap};

    use super::*;

    /// Fails the test if it is ever serialized.
    struct Untouchable;

    impl Serialize for Untouchable {
        fn serialize<S: ser::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
            panic!("a redacted literal's payload was visited")
        }
    }

    #[derive(Serialize)]
    #[serde(rename_all = "snake_case")]
    enum Literal {
        F32Array(Untouchable),
        Bytes(Untouchable, Untouchable),
        Object { fields: Untouchable },
        Kept(Box<Literal>),
    }

    #[test]
    fn redacted_literals_are_never_visited() {
        let literals = [
            Literal::F32Array(Untouchable),
            Literal::Bytes(Untouchable, Untouchable),
            Literal::Object {
                fields: Untouchable,
            },
            Literal::Kept(Box::new(Literal::F32Array(Untouchable))),
        ];
        assert_eq!(
            literals.serialize(Redactor).expect("redacted").to_string(),
            r#"[{"redacted_property_value":"f32_array"},{"redacted_property_value":"bytes"},{"redacted_property_value":"object"},{"kept":{"redacted_property_value":"f32_array"}}]"#
        );
    }

    /// The one documented difference from `to_value` then redacting: a
    /// literal is replaced before its payload could fail.
    #[test]
    fn a_literal_payload_serde_json_rejects_is_still_redacted() {
        #[derive(Serialize)]
        #[serde(rename_all = "snake_case")]
        enum Literal {
            Object(HashMap<Vec<u8>, u8>),
        }
        let literal = Literal::Object(HashMap::from([(vec![1], 1)]));
        assert!(serde_json::to_value(&literal).is_err());
        assert_eq!(
            literal.serialize(Redactor).expect("redacted"),
            serde_json::json!({"redacted_property_value": "object"})
        );
    }

    /// The canonical form needs sorted keys; `Object` sorts them itself.
    #[test]
    fn canonical_keys_are_sorted() {
        #[derive(Serialize)]
        struct Unsorted {
            zeta: u8,
            alpha: HashMap<&'static str, u8>,
            mid: Vec<Unsorted>,
        }
        let value = Unsorted {
            zeta: 1,
            alpha: HashMap::from([("z", 1), ("b", 2), ("a", 3), ("y", 4)]),
            mid: vec![Unsorted {
                zeta: 2,
                alpha: HashMap::new(),
                mid: Vec::new(),
            }],
        };
        assert_eq!(
            value.serialize(Redactor).expect("serialized").to_string(),
            r#"{"alpha":{"a":3,"b":2,"y":4,"z":1},"mid":[{"alpha":{},"mid":[],"zeta":2}],"zeta":1}"#
        );
    }

    /// Ties [`REDACTED_KINDS`] to `PropertyValue`: a new variant fails to
    /// compile here until its kind is listed, and the oracle cannot catch a
    /// missing kind because the old pipeline copied the same list.
    #[test]
    fn every_property_value_literal_is_redacted_to_its_kind() {
        use helix_ast::value::PropertyValue;

        let kinds = helix_ast::testing::property_values()
            .into_iter()
            .filter_map(|value| {
                // No `_` arm, so every variant must be named.
                let kind = match &value {
                    PropertyValue::Null => None,
                    PropertyValue::Bool(_) => Some("bool"),
                    PropertyValue::I64(_) => Some("i64"),
                    PropertyValue::DateTime(_) => Some("date_time"),
                    PropertyValue::F64(_) => Some("f64"),
                    PropertyValue::F32(_) => Some("f32"),
                    PropertyValue::String(_) => Some("string"),
                    PropertyValue::Bytes(_) => Some("bytes"),
                    PropertyValue::I64Array(_) => Some("i64_array"),
                    PropertyValue::F64Array(_) => Some("f64_array"),
                    PropertyValue::F32Array(_) => Some("f32_array"),
                    PropertyValue::StringArray(_) => Some("string_array"),
                    PropertyValue::Array(_) => Some("array"),
                    PropertyValue::Object(_) => Some("object"),
                };
                let expected = kind.map_or_else(
                    || Value::from("null"),
                    |kind| serde_json::json!({"redacted_property_value": kind}),
                );
                assert_eq!(
                    value.serialize(Redactor).expect("serialized"),
                    expected,
                    "{value:?}"
                );
                kind
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(kinds, REDACTED_KINDS.into_iter().collect::<BTreeSet<_>>());
    }

    #[test]
    fn single_key_objects_are_redacted_only_for_literal_kinds() {
        let redact = |value: Value| value.serialize(Redactor).expect("serialized").to_string();
        assert_eq!(
            redact(serde_json::json!({"string": "secret"})),
            r#"{"redacted_property_value":"string"}"#
        );
        assert_eq!(
            redact(serde_json::json!({"string": "secret", "other": 1})),
            r#"{"other":1,"string":"secret"}"#
        );
        assert_eq!(
            redact(serde_json::json!({"null": {"date_time": 1}})),
            r#"{"null":{"redacted_property_value":"date_time"}}"#
        );
        assert_eq!(redact(serde_json::json!({})), "{}");
        assert_eq!(redact(serde_json::json!("string")), r#""string""#);
    }

    /// How `serde_json::value::RawValue` serializes, so the test does not
    /// depend on the `raw_value` feature.
    struct RawJson(&'static str);

    impl Serialize for RawJson {
        fn serialize<S: ser::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            use ser::SerializeStruct as _;
            const TOKEN: &str = "$serde_json::private::RawValue";
            let mut raw = serializer.serialize_struct(TOKEN, 1)?;
            raw.serialize_field(TOKEN, self.0)?;
            raw.end()
        }
    }

    #[test]
    fn raw_json_fails_closed_instead_of_reaching_telemetry_unredacted() {
        assert!(RawJson(r#"{"string":"secret"}"#)
            .serialize(Redactor)
            .is_err());
        assert!([RawJson("1")].serialize(Redactor).is_err());
    }
}
