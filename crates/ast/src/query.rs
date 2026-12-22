use std::collections::BTreeMap;

use helix_ast_arena_derive::ArenaMirror;
use serde::de::{MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::arena::{self, ArenaDeserialize, IntoOwned};
use crate::batch::{ArenaBatchQuery, BatchQuery, ReadBatch, WriteBatch};
use crate::value::PropertyValue;
/// Declared query parameter shape.
///
/// Each family serializes as its snake_case name (`"date_time"`), an array as
/// `{"array": <element type>}`, and an object with declared fields as
/// `{"object": {"<field>": <type>, ...}}`, and a type that also accepts
/// `null` as `{"nullable": <type>}`. A bare `"object"` accepts any object and
/// validates its fields like [`QueryParamType::Value`].
///
/// ```
/// use helix_ast::query::{ObjectFields, QueryParamType};
///
/// let row = ObjectFields::new([
///     ("email", QueryParamType::String),
///     ("created_at", QueryParamType::DateTime),
/// ])
/// .unwrap();
/// let rows = QueryParamType::Array(Box::new(QueryParamType::Record(row)));
/// let json = serde_json::to_string(&rows).unwrap();
/// assert_eq!(
///     json,
///     r#"{"array":{"object":{"created_at":"date_time","email":"string"}}}"#
/// );
/// assert_eq!(serde_json::from_str::<QueryParamType>(&json).unwrap(), rows);
/// assert_eq!(
///     serde_json::from_str::<QueryParamType>(r#""object""#).unwrap(),
///     QueryParamType::Object
/// );
/// // A declaration names at least one field, each once.
/// assert!(serde_json::from_str::<QueryParamType>(r#"{"object":{}}"#).is_err());
/// assert!(serde_json::from_str::<QueryParamType>(r#"{"object":{"a":"i64","a":"bool"}}"#).is_err());
/// assert_eq!(
///     serde_json::from_str::<QueryParamType>(r#"{"nullable":"date_time"}"#).unwrap(),
///     QueryParamType::Nullable(Box::new(QueryParamType::DateTime))
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryParamType {
    /// Boolean.
    Bool,
    /// 64-bit integer.
    I64,
    /// 64-bit float.
    F64,
    /// 32-bit float.
    F32,
    /// String.
    String,
    /// Datetime.
    DateTime,
    /// Bytes.
    Bytes,
    /// Any property value.
    Value,
    /// Any object; its fields are validated like [`QueryParamType::Value`].
    Object,
    /// An object with the declared fields, each normalized to its declared
    /// type. An undeclared field is rejected, and so is a missing one unless
    /// it is declared [`QueryParamType::Nullable`]: an omitted nullable field
    /// stays absent rather than becoming `null`. `null` satisfies only a
    /// [`QueryParamType::Value`] or [`QueryParamType::Nullable`] field.
    Record(ObjectFields),
    /// Array.
    Array(Box<QueryParamType>),
    /// `null`, or a value of the inner type normalized to it, such as an
    /// optional datetime column in bulk-imported rows. As a
    /// [`QueryParamType::Record`] field it may also be omitted.
    Nullable(Box<QueryParamType>),
}

/// The wire spelling: `date_time`, `array of i64`, `nullable date_time`, and
/// `object` for any object, so an error names a typed object without
/// repeating its whole declaration.
impl std::fmt::Display for QueryParamType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Bool => f.write_str("bool"),
            Self::I64 => f.write_str("i64"),
            Self::F64 => f.write_str("f64"),
            Self::F32 => f.write_str("f32"),
            Self::String => f.write_str("string"),
            Self::DateTime => f.write_str("date_time"),
            Self::Bytes => f.write_str("bytes"),
            Self::Value => f.write_str("value"),
            Self::Object => f.write_str("object"),
            Self::Record(_) => f.write_str("object with declared fields"),
            Self::Array(inner) => write!(f, "array of {inner}"),
            Self::Nullable(inner) => write!(f, "nullable {inner}"),
        }
    }
}

impl Serialize for QueryParamType {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        const NAME: &str = "QueryParamType";
        let (index, variant) = match self {
            Self::Record(fields) => {
                return serializer.serialize_newtype_variant(NAME, 9, "object", fields);
            }
            Self::Array(inner) => {
                return serializer.serialize_newtype_variant(NAME, 10, "array", inner);
            }
            Self::Nullable(inner) => {
                return serializer.serialize_newtype_variant(NAME, 11, "nullable", inner);
            }
            Self::Bool => (0, "bool"),
            Self::I64 => (1, "i64"),
            Self::F64 => (2, "f64"),
            Self::F32 => (3, "f32"),
            Self::String => (4, "string"),
            Self::DateTime => (5, "date_time"),
            Self::Bytes => (6, "bytes"),
            Self::Value => (7, "value"),
            Self::Object => (8, "object"),
        };
        serializer.serialize_unit_variant(NAME, index, variant)
    }
}

impl<'de> Deserialize<'de> for QueryParamType {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        /// The families written as a bare name.
        #[derive(Deserialize)]
        #[serde(rename_all = "snake_case")]
        enum Named {
            Bool,
            I64,
            F64,
            F32,
            String,
            DateTime,
            Bytes,
            Value,
            Object,
        }
        /// The families written as a one-key object around their contents.
        #[derive(Deserialize)]
        #[serde(rename_all = "snake_case")]
        enum Nested {
            Array(Box<QueryParamType>),
            Object(ObjectFields),
            Nullable(Box<QueryParamType>),
        }
        struct TypeVisitor;
        impl<'de> Visitor<'de> for TypeVisitor {
            type Value = QueryParamType;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter
                    .write_str("a parameter type name, {\"array\": ...}, {\"object\": {...}} or {\"nullable\": ...}")
            }

            fn visit_str<E: serde::de::Error>(self, name: &str) -> Result<Self::Value, E> {
                Named::deserialize(serde::de::value::StrDeserializer::<E>::new(name)).map(|named| {
                    match named {
                        Named::Bool => QueryParamType::Bool,
                        Named::I64 => QueryParamType::I64,
                        Named::F64 => QueryParamType::F64,
                        Named::F32 => QueryParamType::F32,
                        Named::String => QueryParamType::String,
                        Named::DateTime => QueryParamType::DateTime,
                        Named::Bytes => QueryParamType::Bytes,
                        Named::Value => QueryParamType::Value,
                        Named::Object => QueryParamType::Object,
                    }
                })
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let nested =
                    Nested::deserialize(serde::de::value::MapAccessDeserializer::new(&mut map))?;
                // The enum reads one entry; a second would otherwise be ignored.
                if map.next_key::<serde::de::IgnoredAny>()?.is_some() {
                    return Err(serde::de::Error::custom(
                        "a parameter type object must have exactly one key",
                    ));
                }
                Ok(match nested {
                    Nested::Array(inner) => QueryParamType::Array(inner),
                    Nested::Object(fields) => QueryParamType::Record(fields),
                    Nested::Nullable(inner) => QueryParamType::Nullable(inner),
                })
            }
        }
        deserializer.deserialize_any(TypeVisitor)
    }
}

/// The fields of a [`QueryParamType::Record`]: at least one, each with a
/// non-empty name given once.
///
/// ```
/// use helix_ast::query::{ObjectFields, QueryError, QueryParamType};
///
/// let fields = ObjectFields::new([("at", QueryParamType::DateTime)]).unwrap();
/// assert_eq!(fields.get("at"), Some(&QueryParamType::DateTime));
/// assert!(matches!(
///     ObjectFields::new(Vec::<(String, QueryParamType)>::new()),
///     Err(QueryError::EmptyObjectFields)
/// ));
/// assert!(matches!(
///     ObjectFields::new([("", QueryParamType::String)]),
///     Err(QueryError::EmptyObjectFieldName)
/// ));
/// assert!(matches!(
///     ObjectFields::new([("a", QueryParamType::I64), ("a", QueryParamType::Bool)]),
///     Err(QueryError::DuplicateObjectField(name)) if name == "a"
/// ));
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct ObjectFields(BTreeMap<String, QueryParamType>);

impl ObjectFields {
    /// Declare fields, rejecting an empty list, an empty name and a repeated
    /// name.
    ///
    /// # Errors
    ///
    /// [`QueryError::EmptyObjectFields`] for no fields,
    /// [`QueryError::EmptyObjectFieldName`] for an empty field name, and
    /// [`QueryError::DuplicateObjectField`] for a name given twice.
    pub fn new(
        fields: impl IntoIterator<Item = (impl Into<String>, QueryParamType)>,
    ) -> Result<Self, QueryError> {
        let fields = fields
            .into_iter()
            .try_fold(BTreeMap::new(), |mut fields, (name, ty)| {
                let name = name.into();
                if name.is_empty() {
                    return Err(QueryError::EmptyObjectFieldName);
                }
                match fields.contains_key(&name) {
                    true => Err(QueryError::DuplicateObjectField(name)),
                    false => {
                        fields.insert(name, ty);
                        Ok(fields)
                    }
                }
            })?;
        match fields.is_empty() {
            true => Err(QueryError::EmptyObjectFields),
            false => Ok(Self(fields)),
        }
    }

    /// The declared type of `name`.
    pub fn get(&self, name: &str) -> Option<&QueryParamType> {
        self.0.get(name)
    }

    /// Fields in name order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &QueryParamType)> {
        self.0.iter().map(|(name, ty)| (name.as_str(), ty))
    }
}

impl<'de> Deserialize<'de> for ObjectFields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct FieldsVisitor;
        impl<'de> Visitor<'de> for FieldsVisitor {
            type Value = ObjectFields;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an object of field types")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut fields = Vec::with_capacity(map.size_hint().unwrap_or(0).min(64));
                while let Some(field) = map.next_entry::<String, QueryParamType>()? {
                    fields.push(field);
                }
                ObjectFields::new(fields).map_err(serde::de::Error::custom)
            }
        }
        deserializer.deserialize_map(FieldsVisitor)
    }
}

/// Query request type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ArenaMirror)]
#[serde(rename_all = "lowercase")]
pub enum QueryRequestType {
    /// Read-only query.
    Read,
    /// Write-capable query.
    Write,
}

/// JSON-compatible query parameter value.
///
/// Each variant serializes as its bare JSON form. Deserialization maps JSON
/// back onto the variants: integers become [`QueryValue::I64`] when they fit
/// and [`QueryValue::F64`] otherwise, other numbers become
/// [`QueryValue::F64`], and a repeated object key keeps its last value. JSON
/// never produces [`QueryValue::F32`] or [`QueryValue::DateTime`]; typed
/// `f32` and `date_time` parameters normalize into them. A datetime
/// serializes as its canonical RFC3339 UTC string with millisecond precision,
/// so a normalized request round-trips through JSON to the same value.
///
/// ```
/// use std::collections::BTreeMap;
/// use helix_ast::query::QueryValue;
/// let value: QueryValue =
///     simd_json::from_reader(r#"[null, -1, 18446744073709551615, 0.5, "a\n", {"k": 1, "k": true}]"#.as_bytes())
///         .unwrap();
/// assert_eq!(
///     value,
///     QueryValue::Array(vec![
///         QueryValue::Null,
///         QueryValue::I64(-1),
///         QueryValue::F64(u64::MAX as f64),
///         QueryValue::F64(0.5),
///         QueryValue::String("a\n".to_owned()),
///         QueryValue::Object(BTreeMap::from([("k".to_owned(), QueryValue::Bool(true))])),
///     ])
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum QueryValue {
    /// Null.
    Null,
    /// Boolean.
    Bool(bool),
    /// 64-bit signed integer.
    I64(i64),
    /// 64-bit float.
    F64(f64),
    /// 32-bit float.
    F32(f32),
    /// UTC datetime as epoch milliseconds. Only a declared `date_time`
    /// parameter produces it; untyped JSON strings stay [`QueryValue::String`].
    #[serde(serialize_with = "serialize_datetime_millis")]
    DateTime(i64),
    /// String.
    String(String),
    /// Array.
    Array(Vec<QueryValue>),
    /// Object.
    Object(BTreeMap<String, QueryValue>),
}

fn serialize_datetime_millis<S: Serializer>(
    millis: &i64,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    crate::value::DateTime::from_millis(*millis)
        .to_rfc3339()
        .ok_or_else(|| {
            serde::ser::Error::custom(format!(
                "datetime millis '{millis}' cannot be rendered as RFC3339"
            ))
        })
        .and_then(|rendered| serializer.serialize_str(&rendered))
}

/// Most parameter values an array reserves from a deserializer's length hint
/// before seeing them: serde's own 1 MiB cap for 32-byte values.
const MAX_HINTED_VALUES: usize = 1024 * 1024 / size_of::<QueryValue>();

/// Builds each value directly from the deserializer's events. A derived
/// untagged impl buffers the value and then copies every nested subtree once
/// per level while it tries variants, so its peak memory grows with depth
/// times size.
impl<'de> Deserialize<'de> for QueryValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct QueryValueVisitor;

        impl<'de> Visitor<'de> for QueryValueVisitor {
            type Value = QueryValue;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON value")
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(QueryValue::Null)
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(QueryValue::Null)
            }

            fn visit_some<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
            where
                D: Deserializer<'de>,
            {
                QueryValue::deserialize(deserializer)
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
                Ok(QueryValue::Bool(value))
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(QueryValue::I64(value))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
                Ok(i64::try_from(value).map_or(QueryValue::F64(value as f64), QueryValue::I64))
            }

            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E> {
                Ok(QueryValue::F64(value))
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
                Ok(QueryValue::String(value.to_owned()))
            }

            fn visit_string<E>(self, value: String) -> Result<Self::Value, E> {
                Ok(QueryValue::String(value))
            }

            // `visit_seq` and `visit_map` recurse once per level of request
            // nesting, so they use plain loops: iterator adapters here made
            // each level's release-build stack frame about half again larger.
            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                // Trust a length hint (simd-json gives exact ones) only as
                // far as serde does, so a hostile hint cannot reserve much.
                let hint = seq.size_hint().unwrap_or(0).min(MAX_HINTED_VALUES);
                let mut values = Vec::with_capacity(hint);
                while let Some(value) = seq.next_element()? {
                    values.push(value);
                }
                // Parameters live through execution, and growth by doubling
                // leaves up to half of a long array (a bulk insert's
                // embeddings) unused, so arrays keep exactly their length.
                if values.capacity() > values.len() {
                    values.shrink_to_fit();
                }
                Ok(QueryValue::Array(values))
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                // Inserting in document order lets a repeated key keep its last value.
                let mut values = BTreeMap::new();
                while let Some((name, value)) = map.next_entry()? {
                    values.insert(name, value);
                }
                Ok(QueryValue::Object(values))
            }
        }

        deserializer.deserialize_any(QueryValueVisitor)
    }
}

impl From<&QueryValue> for PropertyValue {
    fn from(value: &QueryValue) -> Self {
        match value {
            QueryValue::Null => Self::Null,
            QueryValue::Bool(value) => Self::Bool(*value),
            QueryValue::I64(value) => Self::I64(*value),
            QueryValue::F64(value) => Self::F64(*value),
            QueryValue::F32(value) => Self::F32(*value),
            QueryValue::DateTime(value) => Self::DateTime(*value),
            QueryValue::String(value) => Self::String(value.clone()),
            QueryValue::Array(values) => {
                Self::Array(values.iter().map(PropertyValue::from).collect())
            }
            QueryValue::Object(values) => Self::Object(
                values
                    .iter()
                    .map(|(name, value)| (name.clone(), PropertyValue::from(value)))
                    .collect(),
            ),
        }
    }
}

/// Query serialization errors.
#[derive(Debug)]
pub enum QueryError {
    /// JSON serialization error.
    Serialize(serde_json::Error),
    /// UTF-8 conversion error.
    Utf8(std::string::FromUtf8Error),
    /// Bytes cannot be represented safely in query parameters.
    UnsupportedBytesParameter(String),
    /// Datetime could not be rendered.
    InvalidDateTimeParameter {
        /// Parameter path.
        path: String,
        /// Raw millis.
        millis: i64,
    },
    /// Parameter names must be non-empty.
    InvalidParameterName,
    /// Parameter names must be unique within one request.
    DuplicateParameterName(String),
    /// Typed and untyped parameters cannot be mixed.
    MixedParameterModes,
    /// A value does not satisfy its declared schema.
    ParameterTypeMismatch {
        /// Parameter path.
        path: String,
        /// Expected schema.
        expected: QueryParamType,
        /// Observed JSON value family.
        actual: &'static str,
    },
    /// A request or parameter nests deeper than recursive consumers accept.
    NestingTooDeep {
        /// The request, or the parameter's path.
        path: String,
        /// Deepest accepted nesting.
        maximum: usize,
    },
    /// Typed parameter names must exactly match value names.
    ParameterNameMismatch {
        /// Declared names without values.
        missing_values: Vec<String>,
        /// Value names without declarations.
        extra_values: Vec<String>,
    },
    /// Write batches always search strongly, so they cannot request eventual search.
    EventualWriteSearchConsistency,
    /// An object declaration must name at least one field.
    EmptyObjectFields,
    /// An object parameter field name must not be empty.
    EmptyObjectFieldName,
    /// An object declaration names a field twice.
    DuplicateObjectField(String),
    /// An object's fields do not match its declared fields.
    ObjectFieldMismatch {
        /// The object's path.
        path: String,
        /// Declared fields the object lacks that are not nullable.
        missing_fields: Vec<String>,
        /// Object fields that are not declared.
        extra_fields: Vec<String>,
    },
}

impl QueryError {
    /// Bytes parameter error.
    pub fn unsupported_bytes(path: impl Into<String>) -> Self {
        Self::UnsupportedBytesParameter(path.into())
    }

    /// Datetime parameter error.
    pub fn invalid_datetime(path: impl Into<String>, millis: i64) -> Self {
        Self::InvalidDateTimeParameter {
            path: path.into(),
            millis,
        }
    }
}

impl std::fmt::Display for QueryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Serialize(err) => write!(f, "json serialization error: {err}"),
            Self::Utf8(err) => write!(f, "utf8 conversion error: {err}"),
            Self::UnsupportedBytesParameter(path) => write!(
                f,
                "parameter '{path}' uses bytes, which the query JSON route cannot represent"
            ),
            Self::InvalidDateTimeParameter { path, millis } => write!(
                f,
                "parameter '{path}' uses datetime millis '{millis}', which cannot be rendered as RFC3339"
            ),
            Self::InvalidParameterName => write!(f, "parameter name must not be empty"),
            Self::DuplicateParameterName(name) => {
                write!(f, "parameter name '{name}' is duplicated")
            }
            Self::MixedParameterModes => {
                write!(f, "typed and untyped query parameters cannot be mixed")
            }
            Self::ParameterTypeMismatch {
                path,
                expected,
                actual,
            } => write!(
                f,
                "parameter '{path}' expected {expected}, but received {actual}"
            ),
            Self::NestingTooDeep { path, maximum } => {
                write!(f, "{path} nests deeper than {maximum} levels")
            }
            Self::ParameterNameMismatch {
                missing_values,
                extra_values,
            } => write!(
                f,
                "parameter schema names do not match values (missing values: {missing_values:?}, extra values: {extra_values:?})"
            ),
            Self::EventualWriteSearchConsistency => write!(
                f,
                "search_consistency \"eventual\" is only valid for read requests; write batches always search strongly"
            ),
            Self::EmptyObjectFields => {
                write!(f, "an object parameter type must declare at least one field")
            }
            Self::EmptyObjectFieldName => {
                write!(f, "object parameter field name must not be empty")
            }
            Self::DuplicateObjectField(name) => {
                write!(f, "object parameter field '{name}' is declared twice")
            }
            Self::ObjectFieldMismatch {
                path,
                missing_fields,
                extra_fields,
            } => write!(
                f,
                "parameter '{path}' fields do not match its declared fields (missing: {missing_fields:?}, undeclared: {extra_fields:?})"
            ),
        }
    }
}

impl std::error::Error for QueryError {}

impl From<serde_json::Error> for QueryError {
    fn from(value: serde_json::Error) -> Self {
        Self::Serialize(value)
    }
}

impl From<std::string::FromUtf8Error> for QueryError {
    fn from(value: std::string::FromUtf8Error) -> Self {
        Self::Utf8(value)
    }
}

#[derive(Debug, Clone, PartialEq)]
enum QueryParameters {
    Untyped(BTreeMap<String, QueryValue>),
    Typed {
        values: BTreeMap<String, QueryValue>,
        types: BTreeMap<String, QueryParamType>,
    },
}

impl Default for QueryParameters {
    fn default() -> Self {
        Self::Untyped(BTreeMap::new())
    }
}

/// Request-level visibility of committed but not yet indexed vector/text data.
///
/// Consistency is chosen per request, never per index. Write batches always
/// search strongly and see their own uncommitted changes.
///
/// ```
/// use helix_ast::query::SearchConsistency;
///
/// assert_eq!(SearchConsistency::default(), SearchConsistency::Strong);
/// assert_eq!(simd_json::to_string(&SearchConsistency::Eventual).unwrap(), "\"eventual\"");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, ArenaMirror)]
#[serde(rename_all = "snake_case")]
pub enum SearchConsistency {
    /// Every committed graph change in the serving node's pinned snapshot is
    /// searchable, including changes the index worker has not published yet.
    /// A search whose answer lies behind too many unpublished changes fails
    /// with retryable index backpressure rather than miss any.
    #[default]
    Strong,
    /// Searches overlay a bounded budget of the oldest unpublished changes
    /// and never fail for lack of publication; the rest become visible once
    /// the index worker publishes them.
    ///
    /// Until then those entities are served as last published: a search,
    /// whole-index or prefiltered, ranks them by their last published value
    /// and misses changes not yet published.
    ///
    /// A text search returns only nodes and edges whose current record
    /// still holds a document in the searched partition (the index's label,
    /// a valid indexed property and the searched tenant); it drops the
    /// others and fills its limit past them. A vector search may return a
    /// node or edge that has since moved to another tenant partition,
    /// changed label, or lost the indexed property.
    /// [`Self::Strong`] never returns such a row.
    Eventual,
}

/// Full query request.
///
/// The request kind is derived from the closed [`BatchQuery`] variant. The
/// serializer retains the redundant legacy `request_type` wire field, while
/// deserialization rejects disagreement between the two tags.
#[derive(Debug, Clone, PartialEq)]
pub struct QueryRequest {
    /// Optional query name.
    query_name: Option<String>,
    /// Query AST payload.
    query: BatchQuery,
    parameters: QueryParameters,
    /// Visibility of unpublished vector/text work for searches in this request.
    search_consistency: SearchConsistency,
}

/// Deepest JSON nesting a native request may use. Every JSON entry point
/// enforces it before parsing.
pub const MAX_REQUEST_JSON_DEPTH: usize = 255;

/// JSON levels a parameter's value or declared type sits under in a request
/// body: the body itself and its `parameters` or `parameter_types` map.
///
/// Parameters are bounded in this same unit, JSON levels of the body, when
/// they are built in memory and when they are parsed, so a request built
/// within the bound also parses.
///
/// A declared object level is two JSON levels (`{"object": {"<field>": ...}}`)
/// and its value one, so a record nests at most 126 levels:
///
/// ```
/// use helix_ast::batch::read_batch;
/// use helix_ast::query::{
///     ObjectFields, QueryParamType, QueryRequest, QueryValue, MAX_REQUEST_JSON_DEPTH,
///     PARAMETER_JSON_DEPTH,
/// };
/// let declared = |levels: usize| (0..levels).fold(QueryParamType::I64, |inner, _| {
///     QueryParamType::Record(ObjectFields::new([("k", inner)]).unwrap())
/// });
/// let nested = |levels: usize| (0..levels).fold(QueryValue::I64(1), |inner, _| {
///     QueryValue::Object([("k".to_owned(), inner)].into())
/// });
/// let deepest = (MAX_REQUEST_JSON_DEPTH - PARAMETER_JSON_DEPTH) / 2;
/// assert_eq!(deepest, 126);
/// let request = QueryRequest::read(read_batch())
///     .with_typed_parameter("p", declared(deepest), nested(deepest))
///     .unwrap();
/// # // An unoptimized parser needs more than the default stack this deep.
/// # std::thread::Builder::new().stack_size(64 << 20).spawn(move || {
/// assert!(QueryRequest::from_json_slice(request.to_json_string().unwrap().as_bytes()).is_ok());
/// # }).unwrap().join().unwrap();
/// assert!(QueryRequest::read(read_batch())
///     .with_typed_parameter("p", declared(deepest + 1), nested(deepest + 1))
///     .is_err());
/// ```
pub const PARAMETER_JSON_DEPTH: usize = 2;

/// Reject JSON nested deeper than [`MAX_REQUEST_JSON_DEPTH`] with one flat
/// pass that tracks only the depth. Every JSON backend runs it first, so the
/// bound does not depend on which parser reads the body.
pub(crate) fn check_json_depth<E: serde::de::Error>(bytes: &[u8]) -> Result<(), E> {
    // Nesting never exceeds the number of `[` and `{` bytes, wherever they
    // appear, so one count settles almost every request. `byte | 0x20` maps
    // exactly `[` and `{` to `{`; counting 255-byte chunks in `u8` lanes
    // vectorizes.
    let opens = bytes
        .chunks(usize::from(u8::MAX))
        .map(|chunk| {
            usize::from(
                chunk
                    .iter()
                    .fold(0_u8, |opens, &byte| opens + u8::from(byte | 0x20 == b'{')),
            )
        })
        .sum::<usize>();
    if opens <= MAX_REQUEST_JSON_DEPTH {
        return Ok(());
    }
    // An 8-byte word outside strings without a quote or bracket keeps the
    // depth, so it is skipped whole; numeric arrays such as vectors are
    // mostly such words. `| 0x20` folds `[`/`{` to `{` and `]`/`}` to `}`.
    const WORD: usize = size_of::<u64>();
    const ONES: u64 = u64::from_ne_bytes([0x01; WORD]);
    let holds = |word: u64, byte: u8| {
        let equal = word ^ (ONES * u64::from(byte));
        equal.wrapping_sub(ONES) & !equal & (ONES << 7) != 0
    };
    let mut depth = 0_usize;
    let mut rest = bytes;
    loop {
        if let Some(word) = rest.first_chunk::<WORD>() {
            let word = u64::from_ne_bytes(*word);
            let folded = word | (ONES * 0x20);
            if !(holds(word, b'"') || holds(folded, b'{') || holds(folded, b'}')) {
                rest = &rest[WORD..];
                continue;
            }
        }
        let Some((&byte, tail)) = rest.split_first() else {
            return Ok(());
        };
        rest = tail;
        match byte {
            b'[' | b'{' if depth == MAX_REQUEST_JSON_DEPTH => {
                return Err(E::custom(format!(
                    "JSON nesting exceeds {MAX_REQUEST_JSON_DEPTH} levels"
                )));
            }
            b'[' | b'{' => depth += 1,
            b']' | b'}' => depth = depth.saturating_sub(1),
            // A string ends at its next unescaped quote; nothing inside it
            // is structure. An unterminated string ends the body.
            b'"' => loop {
                let Some(end) = rest.iter().position(|&byte| matches!(byte, b'"' | b'\\')) else {
                    return Ok(());
                };
                let escaped = rest[end] == b'\\';
                rest = rest
                    .get(end + 1 + usize::from(escaped)..)
                    .unwrap_or_default();
                if !escaped {
                    break;
                }
            },
            _ => {}
        }
    }
}

impl QueryRequest {
    /// Parse a request from JSON bytes. simd-json parses in place, so this
    /// copies `bytes` first; a caller that owns a mutable body should use
    /// [`Self::from_json_slice_mut`] instead.
    ///
    /// ```
    /// use helix_ast::query::{QueryRequest, MAX_REQUEST_JSON_DEPTH};
    /// let deep = format!("{{\"x\":{}", "[".repeat(MAX_REQUEST_JSON_DEPTH));
    /// assert!(QueryRequest::from_json_slice(deep.as_bytes())
    ///     .unwrap_err()
    ///     .to_string()
    ///     .contains("nesting"));
    /// ```
    pub fn from_json_slice(bytes: &[u8]) -> simd_json::Result<Self> {
        Self::from_json_slice_mut(&mut bytes.to_vec())
    }

    /// Parse a request in place with simd-json, which selects its SIMD
    /// implementation for the running CPU at runtime. A flat scan bounds the
    /// nesting first, so no body can exhaust the parsing thread's stack.
    /// simd-json rewrites `bytes` while it unescapes strings, so the body is
    /// not reusable after.
    ///
    /// ```
    /// use helix_ast::query::QueryRequest;
    ///
    /// let mut body = br#"{"request_type":"read","query":{"read":{"entries":[]}}}"#.to_vec();
    /// let request = QueryRequest::from_json_slice_mut(&mut body).unwrap();
    /// assert_eq!(request, QueryRequest::from_json_slice(
    ///     br#"{"request_type":"read","query":{"read":{"entries":[]}}}"#,
    /// ).unwrap());
    /// ```
    pub fn from_json_slice_mut(bytes: &mut [u8]) -> simd_json::Result<Self> {
        check_json_depth::<simd_json::Error>(bytes)?;
        simd_json::serde::from_slice(bytes)
    }

    /// [`Self::from_json_slice_mut`] reusing simd-json's padding, structural
    /// index and string buffers across requests.
    ///
    /// ```
    /// use helix_ast::query::QueryRequest;
    ///
    /// let mut buffers = simd_json::Buffers::default();
    /// for _ in 0..2 {
    ///     let mut body = br#"{"request_type":"read","query":{"read":{"entries":[]}}}"#.to_vec();
    ///     assert!(QueryRequest::from_json_slice_mut_with_buffers(&mut body, &mut buffers).is_ok());
    /// }
    /// ```
    pub fn from_json_slice_mut_with_buffers(
        bytes: &mut [u8],
        buffers: &mut simd_json::Buffers,
    ) -> simd_json::Result<Self> {
        check_json_depth::<simd_json::Error>(bytes)?;
        simd_json::serde::from_slice_with_buffers(bytes, buffers)
    }

    /// Check with one iterative pass that no batch entry, step, predicate,
    /// expression or value nests more than [`MAX_REQUEST_JSON_DEPTH`] levels.
    /// Planning, execution and telemetry walk a request recursively; a JSON
    /// request is bounded by its text, and this bounds one built in memory.
    /// Parameter values are bounded when they enter the request (parsing and
    /// every insert builder check them), so the pass walks only the batch:
    /// a bulk insert's parameters are most of its size.
    ///
    /// ```
    /// use helix_ast::{batch, query::QueryRequest, traversal};
    /// let chain = (0..10_000).fold(traversal::g().n_with_label("User"), |t, _| t.dedup());
    /// let request = QueryRequest::read(batch::read_batch().var_as("x", chain).returning(["x"]));
    /// assert!(request.check_nesting().is_err());
    /// # std::mem::forget(request);
    /// ```
    pub fn check_nesting(&self) -> Result<(), QueryError> {
        let entries = match &self.query {
            BatchQuery::Read(batch) => batch.entries(),
            BatchQuery::Write(batch) => &batch.entries,
        };
        match crate::nesting::within(
            entries.iter().map(crate::nesting::Node::Entry),
            MAX_REQUEST_JSON_DEPTH,
        ) {
            true => Ok(()),
            false => Err(QueryError::NestingTooDeep {
                path: "request".to_owned(),
                maximum: MAX_REQUEST_JSON_DEPTH,
            }),
        }
    }

    fn new(query: BatchQuery) -> Self {
        Self {
            query_name: None,
            query,
            parameters: QueryParameters::default(),
            search_consistency: SearchConsistency::Strong,
        }
    }

    /// Create a read request.
    pub fn read(query: ReadBatch) -> Self {
        Self::new(BatchQuery::Read(query))
    }

    /// Create a write request.
    pub fn write(query: WriteBatch) -> Self {
        Self::new(BatchQuery::Write(query))
    }

    /// Derived request kind.
    pub const fn request_type(&self) -> QueryRequestType {
        match self.query {
            BatchQuery::Read(_) => QueryRequestType::Read,
            BatchQuery::Write(_) => QueryRequestType::Write,
        }
    }

    /// Closed query payload.
    pub const fn query(&self) -> &BatchQuery {
        &self.query
    }

    /// Optional query name.
    pub fn query_name(&self) -> Option<&str> {
        self.query_name.as_deref()
    }

    /// Search visibility requested for unpublished vector/text work.
    pub const fn search_consistency(&self) -> SearchConsistency {
        self.search_consistency
    }

    /// Selects search visibility for this request.
    ///
    /// Write batches always search strongly, so selecting eventual search for
    /// a write request is rejected.
    ///
    /// ```
    /// use helix_ast::{batch, query::{QueryRequest, SearchConsistency}, traversal};
    /// use helix_ast::graph::NodeRef;
    ///
    /// let read = QueryRequest::read(
    ///     batch::read_batch()
    ///         .var_as("nodes", traversal::g().n(NodeRef::all()))
    ///         .returning(["nodes"]),
    /// )
    /// .with_search_consistency(SearchConsistency::Eventual)
    /// .unwrap();
    /// assert_eq!(read.search_consistency(), SearchConsistency::Eventual);
    /// assert!(read.to_json_string().unwrap().contains("\"search_consistency\":\"eventual\""));
    ///
    /// let write = QueryRequest::write(
    ///     batch::write_batch().var_as("created", traversal::g().add_n("Doc", Vec::<(&str, &str)>::new())),
    /// );
    /// assert!(write.with_search_consistency(SearchConsistency::Eventual).is_err());
    /// ```
    pub fn with_search_consistency(
        mut self,
        consistency: SearchConsistency,
    ) -> Result<Self, QueryError> {
        if consistency == SearchConsistency::Eventual
            && self.request_type() == QueryRequestType::Write
        {
            return Err(QueryError::EventualWriteSearchConsistency);
        }
        self.search_consistency = consistency;
        Ok(self)
    }

    /// Runtime parameter values.
    pub fn parameters(&self) -> Option<&BTreeMap<String, QueryValue>> {
        let values = match &self.parameters {
            QueryParameters::Untyped(values) | QueryParameters::Typed { values, .. } => values,
        };
        (!values.is_empty()).then_some(values)
    }

    /// Declared parameter schema, when the request uses typed parameters.
    pub fn parameter_types(&self) -> Option<&BTreeMap<String, QueryParamType>> {
        match &self.parameters {
            QueryParameters::Untyped(_) => None,
            QueryParameters::Typed { types, .. } => Some(types),
        }
    }

    /// Consume the validated request into its closed query and runtime values.
    pub fn into_query(self) -> (BatchQuery, BTreeMap<String, QueryValue>) {
        let values = match self.parameters {
            QueryParameters::Untyped(values) | QueryParameters::Typed { values, .. } => values,
        };
        (self.query, values)
    }

    /// Consume the validated request into its closed query, its runtime
    /// values, and the declared type of each value: none when untyped, and
    /// one per value when typed.
    ///
    /// ```
    /// use helix_ast::batch::read_batch;
    /// use helix_ast::query::{QueryParamType, QueryRequest, QueryValue};
    ///
    /// let request = QueryRequest::read(read_batch())
    ///     .with_typed_parameter("n", QueryParamType::I64, QueryValue::I64(1))
    ///     .unwrap();
    /// let (_, values, types) = request.into_query_with_types();
    /// assert_eq!(values["n"], QueryValue::I64(1));
    /// assert_eq!(types["n"], QueryParamType::I64);
    ///
    /// let (_, _, types) = QueryRequest::read(read_batch()).into_query_with_types();
    /// assert!(types.is_empty());
    /// ```
    pub fn into_query_with_types(
        self,
    ) -> (
        BatchQuery,
        BTreeMap<String, QueryValue>,
        BTreeMap<String, QueryParamType>,
    ) {
        let (values, types) = match self.parameters {
            QueryParameters::Untyped(values) => (values, BTreeMap::new()),
            QueryParameters::Typed { values, types } => (values, types),
        };
        (self.query, values, types)
    }

    /// Insert an explicitly untyped parameter.
    pub fn try_insert_untyped_parameter(
        &mut self,
        name: impl Into<String>,
        value: QueryValue,
    ) -> Result<(), QueryError> {
        let name = name.into();
        validate_parameter_name(&name)?;
        validate_json_value(&value, &name, 0)?;
        match &mut self.parameters {
            QueryParameters::Untyped(values) => {
                if values.contains_key(&name) {
                    return Err(QueryError::DuplicateParameterName(name));
                }
                values.insert(name, value);
                Ok(())
            }
            QueryParameters::Typed { .. } => Err(QueryError::MixedParameterModes),
        }
    }

    /// Insert an explicitly untyped parameter.
    ///
    /// This compatibility builder cannot create an invalid request: invalid
    /// names, values, or typed/untyped mixing panic at the call site.
    pub fn insert_parameter_value(&mut self, name: impl Into<String>, value: QueryValue) {
        self.try_insert_untyped_parameter(name, value)
            .expect("untyped query parameter must be valid");
    }

    /// Atomically insert a typed parameter.
    pub fn try_insert_typed_parameter(
        &mut self,
        name: impl Into<String>,
        ty: QueryParamType,
        value: QueryValue,
    ) -> Result<(), QueryError> {
        let name = name.into();
        validate_parameter_name(&name)?;
        let value = normalize_typed_value(&ty, value, &name)?;
        if matches!(&self.parameters, QueryParameters::Untyped(values) if values.is_empty()) {
            self.parameters = QueryParameters::Typed {
                values: BTreeMap::new(),
                types: BTreeMap::new(),
            };
        }
        match &mut self.parameters {
            QueryParameters::Untyped(_) => Err(QueryError::MixedParameterModes),
            QueryParameters::Typed { values, types } => {
                if values.contains_key(&name) {
                    return Err(QueryError::DuplicateParameterName(name));
                }
                values.insert(name.clone(), value);
                types.insert(name, ty);
                Ok(())
            }
        }
    }

    /// Set query name.
    pub fn set_query_name(&mut self, name: impl Into<String>) {
        self.query_name = Some(name.into());
    }

    /// Clear query name.
    pub fn clear_query_name(&mut self) {
        self.query_name = None;
    }

    /// Add parameter value.
    pub fn with_parameter_value(mut self, name: impl Into<String>, value: QueryValue) -> Self {
        self.insert_parameter_value(name, value);
        self
    }

    /// Add an atomic typed parameter.
    pub fn with_typed_parameter(
        mut self,
        name: impl Into<String>,
        ty: QueryParamType,
        value: QueryValue,
    ) -> Result<Self, QueryError> {
        self.try_insert_typed_parameter(name, ty, value)?;
        Ok(self)
    }

    /// Set query name.
    pub fn with_query_name(mut self, name: impl Into<String>) -> Self {
        self.set_query_name(name);
        self
    }

    /// Serialize to JSON bytes, with serde_json: it writes each `f32` in its
    /// shortest form (`0.9`), where simd-json widens it to `f64` digits
    /// (`0.8999999761581421`), which more than doubles bulk vector requests.
    /// Parsing uses simd-json.
    pub fn to_json_bytes(&self) -> Result<Vec<u8>, QueryError> {
        Ok(serde_json::to_vec(self)?)
    }

    /// Serialize to JSON string.
    pub fn to_json_string(&self) -> Result<String, QueryError> {
        Ok(String::from_utf8(self.to_json_bytes()?)?)
    }
}

#[derive(Serialize)]
struct QueryRequestRef<'a> {
    request_type: QueryRequestType,
    query_name: &'a Option<String>,
    query: &'a BatchQuery,
    #[serde(skip_serializing_if = "Option::is_none")]
    parameters: Option<&'a BTreeMap<String, QueryValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parameter_types: Option<&'a BTreeMap<String, QueryParamType>>,
    /// Omitted for the strong default so existing request bytes are unchanged.
    #[serde(skip_serializing_if = "Option::is_none")]
    search_consistency: Option<SearchConsistency>,
}

impl Serialize for QueryRequest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        QueryRequestRef {
            request_type: self.request_type(),
            query_name: &self.query_name,
            query: &self.query,
            parameters: self.parameters(),
            parameter_types: self.parameter_types(),
            search_consistency: (self.search_consistency != SearchConsistency::Strong)
                .then_some(self.search_consistency),
        }
        .serialize(serializer)
    }
}

#[derive(Deserialize, ArenaMirror)]
struct RawQueryRequest {
    request_type: QueryRequestType,
    #[serde(default)]
    query_name: Option<String>,
    query: BatchQuery,
    // Parameters live through execution, so they stay owned rather than
    // pinning the request's arena until the response is built.
    #[serde(default)]
    #[arena(owned)]
    parameters: Option<UniqueMap<QueryValue>>,
    #[serde(default)]
    #[arena(owned)]
    parameter_types: Option<UniqueMap<QueryParamType>>,
    #[serde(default)]
    search_consistency: Option<SearchConsistency>,
}

struct UniqueMap<T>(BTreeMap<String, T>);

impl<'de, T> Deserialize<'de> for UniqueMap<T>
where
    T: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct UniqueMapVisitor<T>(std::marker::PhantomData<T>);

        impl<'de, T> Visitor<'de> for UniqueMapVisitor<T>
        where
            T: Deserialize<'de>,
        {
            type Value = UniqueMap<T>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an object with unique parameter names")
            }

            fn visit_map<M>(self, mut map: M) -> Result<Self::Value, M::Error>
            where
                M: MapAccess<'de>,
            {
                let mut values = BTreeMap::new();
                while let Some((name, value)) = map.next_entry::<String, T>()? {
                    if values.insert(name.clone(), value).is_some() {
                        return Err(serde::de::Error::custom(
                            QueryError::DuplicateParameterName(name),
                        ));
                    }
                }
                Ok(UniqueMap(values))
            }
        }

        deserializer.deserialize_map(UniqueMapVisitor(std::marker::PhantomData))
    }
}

impl<'de> Deserialize<'de> for QueryRequest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = RawQueryRequest::deserialize(deserializer)?;
        let batch_type = match &raw.query {
            BatchQuery::Read(_) => QueryRequestType::Read,
            BatchQuery::Write(_) => QueryRequestType::Write,
        };
        let (parameters, search_consistency) = validate_raw_request(
            raw.request_type,
            batch_type,
            raw.search_consistency,
            raw.parameters,
            raw.parameter_types,
        )
        .map_err(serde::de::Error::custom)?;
        Ok(Self {
            query_name: raw.query_name,
            query: raw.query,
            parameters,
            search_consistency,
        })
    }
}

/// Why a well-formed raw request is still invalid.
enum RawRequestError {
    /// The declared `request_type` disagrees with the batch variant.
    BatchTypeMismatch,
    /// Search consistency or parameters are invalid.
    Query(QueryError),
}

impl std::fmt::Display for RawRequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BatchTypeMismatch => {
                f.write_str("request_type must match the query batch variant")
            }
            Self::Query(error) => error.fmt(f),
        }
    }
}

/// Everything a request decides beyond its JSON shape. Owned and arena
/// parsing both finish with it, so they reject the same requests with the
/// same messages.
fn validate_raw_request(
    request_type: QueryRequestType,
    batch_type: QueryRequestType,
    search_consistency: Option<SearchConsistency>,
    parameters: Option<UniqueMap<QueryValue>>,
    parameter_types: Option<UniqueMap<QueryParamType>>,
) -> Result<(QueryParameters, SearchConsistency), RawRequestError> {
    if request_type != batch_type {
        return Err(RawRequestError::BatchTypeMismatch);
    }
    let search_consistency = search_consistency.unwrap_or_default();
    if search_consistency == SearchConsistency::Eventual && request_type == QueryRequestType::Write
    {
        return Err(RawRequestError::Query(
            QueryError::EventualWriteSearchConsistency,
        ));
    }
    let values = parameters.map_or_else(BTreeMap::new, |values| values.0);
    let parameters = match parameter_types.map(|types| types.0) {
        None => {
            for (name, value) in &values {
                validate_parameter_name(name).map_err(RawRequestError::Query)?;
                validate_json_value(value, name, 0).map_err(RawRequestError::Query)?;
            }
            QueryParameters::Untyped(values)
        }
        Some(types) => {
            let missing_values = types
                .keys()
                .filter(|name| !values.contains_key(*name))
                .cloned()
                .collect::<Vec<_>>();
            let extra_values = values
                .keys()
                .filter(|name| !types.contains_key(*name))
                .cloned()
                .collect::<Vec<_>>();
            if !missing_values.is_empty() || !extra_values.is_empty() {
                return Err(RawRequestError::Query(QueryError::ParameterNameMismatch {
                    missing_values,
                    extra_values,
                }));
            }
            let values = values
                .into_iter()
                .map(|(name, value)| {
                    validate_parameter_name(&name)?;
                    let ty = types
                        .get(&name)
                        .expect("schema and value names were proven equal");
                    normalize_typed_value(ty, value, &name).map(|value| (name, value))
                })
                .collect::<Result<BTreeMap<_, _>, _>>()
                .map_err(RawRequestError::Query)?;
            QueryParameters::Typed { values, types }
        }
    };
    Ok((parameters, search_consistency))
}

/// A native request parsed into an arena: the arena counterpart of
/// [`QueryRequest`], with the same validation.
///
/// Its batch is an arena tree borrowed from the [`arena::Bump`] it was parsed
/// into, so dropping the request frees nothing node by node; freeing or
/// resetting the arena frees the whole tree at once. Parameters stay owned
/// because they live through execution, after the tree is no longer needed.
///
/// ```
/// use helix_ast::arena::{self, IntoOwned};
/// use helix_ast::query::{ArenaQueryRequest, QueryRequest};
///
/// let body = br#"{"request_type":"read","query":{"read":{"entries":[{"query":{"name":"users","root":{"limit":{"input":{"nodes":{"reference":"all"}},"count":{"literal":10}}}}}],"returns":["users"]}},"parameters":{"tenant":"acme"}}"#;
/// let bump = arena::Bump::new();
/// let request = ArenaQueryRequest::from_json_slice(&bump, body).unwrap();
/// let arena::BatchQuery::Read(batch) = request.query() else { panic!("read batch") };
/// let arena::BatchEntry::Query(query) = batch.entries()[0] else { panic!("query entry") };
/// assert!(matches!(query.root, arena::AstNode::Limit { .. }));
/// assert_eq!(request.into_owned(), QueryRequest::from_json_slice(body).unwrap());
///
/// // Mutations in a read batch are rejected exactly as the owned parse does.
/// let write_in_read = br#"{"request_type":"read","query":{"read":{"entries":[{"query":{"root":{"drop":{"input":{"nodes":{"reference":"all"}}}}}}]}}}"#;
/// assert_eq!(
///     ArenaQueryRequest::from_json_slice(&bump, write_in_read).unwrap_err().to_string(),
///     QueryRequest::from_json_slice(write_in_read).unwrap_err().to_string(),
/// );
/// ```
#[derive(Debug, PartialEq)]
pub struct ArenaQueryRequest<'a> {
    query_name: Option<&'a str>,
    query: ArenaBatchQuery<'a>,
    parameters: QueryParameters,
    search_consistency: SearchConsistency,
}

impl<'a> ArenaQueryRequest<'a> {
    /// Parse a request into `bump`, copying `bytes` first as
    /// [`QueryRequest::from_json_slice`] does.
    ///
    /// # Errors
    ///
    /// Returns every error [`QueryRequest::from_json_slice`] returns for the
    /// same body, and [`arena::ALLOCATION_LIMIT_EXCEEDED`] when `bump` refuses
    /// memory.
    pub fn from_json_slice(bump: &'a arena::Bump, bytes: &[u8]) -> simd_json::Result<Self> {
        Self::from_json_slice_mut(bump, &mut bytes.to_vec())
    }

    /// Parse a request into `bump` in place, after the same flat depth scan
    /// as [`QueryRequest::from_json_slice_mut`].
    ///
    /// # Errors
    ///
    /// Returns every error [`QueryRequest::from_json_slice_mut`] returns for
    /// the same body, and [`arena::ALLOCATION_LIMIT_EXCEEDED`] when `bump`
    /// refuses memory.
    pub fn from_json_slice_mut(bump: &'a arena::Bump, bytes: &mut [u8]) -> simd_json::Result<Self> {
        check_json_depth::<simd_json::Error>(bytes)?;
        Self::deserialize_in(bump, &mut simd_json::Deserializer::from_slice(bytes)?)
    }

    /// [`Self::from_json_slice_mut`] reusing simd-json's buffers.
    ///
    /// # Errors
    ///
    /// As [`Self::from_json_slice_mut`].
    pub fn from_json_slice_mut_with_buffers(
        bump: &'a arena::Bump,
        bytes: &mut [u8],
        buffers: &mut simd_json::Buffers,
    ) -> simd_json::Result<Self> {
        check_json_depth::<simd_json::Error>(bytes)?;
        Self::deserialize_in(
            bump,
            &mut simd_json::Deserializer::from_slice_with_buffers(bytes, buffers)?,
        )
    }

    /// Derived request kind.
    pub const fn request_type(&self) -> QueryRequestType {
        match self.query {
            ArenaBatchQuery::Read(_) => QueryRequestType::Read,
            ArenaBatchQuery::Write(_) => QueryRequestType::Write,
        }
    }

    /// Closed query payload, borrowed from the arena.
    pub const fn query(&self) -> &ArenaBatchQuery<'a> {
        &self.query
    }

    /// Optional query name.
    pub const fn query_name(&self) -> Option<&'a str> {
        self.query_name
    }

    /// Search visibility requested for unpublished vector/text work.
    pub const fn search_consistency(&self) -> SearchConsistency {
        self.search_consistency
    }

    /// Consume the request into its arena batch and owned runtime values.
    pub fn into_query(self) -> (ArenaBatchQuery<'a>, BTreeMap<String, QueryValue>) {
        let values = match self.parameters {
            QueryParameters::Untyped(values) | QueryParameters::Typed { values, .. } => values,
        };
        (self.query, values)
    }
}

/// The arena counterpart of `QueryRequest`'s `Deserialize`.
impl<'a> ArenaDeserialize<'a> for ArenaQueryRequest<'a> {
    fn deserialize_in<'de, D: Deserializer<'de>>(
        bump: &'a arena::Bump,
        deserializer: D,
    ) -> Result<Self, D::Error> {
        let raw = ArenaRawQueryRequest::deserialize_in(bump, deserializer)?;
        let batch_type = match raw.query {
            ArenaBatchQuery::Read(_) => QueryRequestType::Read,
            ArenaBatchQuery::Write(_) => QueryRequestType::Write,
        };
        let (parameters, search_consistency) = validate_raw_request(
            raw.request_type,
            batch_type,
            raw.search_consistency,
            raw.parameters,
            raw.parameter_types,
        )
        .map_err(serde::de::Error::custom)?;
        Ok(Self {
            query_name: raw.query_name,
            query: raw.query,
            parameters,
            search_consistency,
        })
    }
}

impl IntoOwned<QueryRequest> for ArenaQueryRequest<'_> {
    fn into_owned(self) -> QueryRequest {
        QueryRequest {
            query_name: self.query_name.map(str::to_owned),
            query: self.query.into_owned(),
            parameters: self.parameters,
            search_consistency: self.search_consistency,
        }
    }
}

/// A parameter value in an arena: the arena counterpart of [`QueryValue`],
/// parsed by the same rules. Request parsing keeps parameters owned, because
/// they live through execution; this type measures what a separate parameter
/// arena would save.
///
/// ```
/// use helix_ast::arena::{self, IntoOwned};
/// use helix_ast::query::{ArenaQueryValue, QueryValue};
///
/// let bump = arena::Bump::new();
/// let json = r#"[null,-1,18446744073709551615,0.5,"a\n",{"k":true,"k":false}]"#;
/// let mut body = json.as_bytes().to_vec();
/// let mut deserializer = simd_json::Deserializer::from_slice(&mut body).unwrap();
/// let value: ArenaQueryValue<'_> =
///     serde::de::DeserializeSeed::deserialize(arena::Seed::new(&bump), &mut deserializer).unwrap();
/// let owned: QueryValue = simd_json::from_reader(json.as_bytes()).unwrap();
/// assert_eq!(value.into_owned(), owned);
/// ```
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ArenaQueryValue<'a> {
    /// Null.
    Null,
    /// Boolean.
    Bool(bool),
    /// 64-bit signed integer.
    I64(i64),
    /// 64-bit float.
    F64(f64),
    /// 32-bit float.
    F32(f32),
    /// String.
    String(&'a str),
    /// Array.
    Array(&'a [ArenaQueryValue<'a>]),
    /// Object.
    Object(arena::Map<'a, ArenaQueryValue<'a>>),
}

/// `QueryValue`'s visitor, allocating in the arena.
impl<'a> ArenaDeserialize<'a> for ArenaQueryValue<'a> {
    fn deserialize_in<'de, D: Deserializer<'de>>(
        bump: &'a arena::Bump,
        deserializer: D,
    ) -> Result<Self, D::Error> {
        struct ValueVisitor<'a> {
            bump: &'a arena::Bump,
        }

        impl<'a, 'de> Visitor<'de> for ValueVisitor<'a> {
            type Value = ArenaQueryValue<'a>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON value")
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(ArenaQueryValue::Null)
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(ArenaQueryValue::Null)
            }

            fn visit_some<D: Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> Result<Self::Value, D::Error> {
                ArenaQueryValue::deserialize_in(self.bump, deserializer)
            }

            fn visit_bool<E>(self, value: bool) -> Result<Self::Value, E> {
                Ok(ArenaQueryValue::Bool(value))
            }

            fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E> {
                Ok(ArenaQueryValue::I64(value))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E> {
                Ok(i64::try_from(value)
                    .map_or(ArenaQueryValue::F64(value as f64), ArenaQueryValue::I64))
            }

            fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E> {
                Ok(ArenaQueryValue::F64(value))
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                <&'a str as ArenaDeserialize<'a>>::deserialize_in(
                    self.bump,
                    serde::de::value::StrDeserializer::<E>::new(value),
                )
                .map(ArenaQueryValue::String)
            }

            fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
                <&'a [ArenaQueryValue<'a>] as ArenaDeserialize<'a>>::deserialize_in(
                    self.bump,
                    serde::de::value::SeqAccessDeserializer::new(seq),
                )
                .map(ArenaQueryValue::Array)
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
                <arena::Map<'a, ArenaQueryValue<'a>> as ArenaDeserialize<'a>>::deserialize_in(
                    self.bump,
                    serde::de::value::MapAccessDeserializer::new(map),
                )
                .map(ArenaQueryValue::Object)
            }
        }

        deserializer.deserialize_any(ValueVisitor { bump })
    }
}

impl IntoOwned<QueryValue> for ArenaQueryValue<'_> {
    fn into_owned(self) -> QueryValue {
        match self {
            Self::Null => QueryValue::Null,
            Self::Bool(value) => QueryValue::Bool(value),
            Self::I64(value) => QueryValue::I64(value),
            Self::F64(value) => QueryValue::F64(value),
            Self::F32(value) => QueryValue::F32(value),
            Self::String(value) => QueryValue::String(value.to_owned()),
            Self::Array(values) => QueryValue::Array(values.into_owned()),
            Self::Object(values) => QueryValue::Object(values.into_owned()),
        }
    }
}

fn validate_parameter_name(name: &str) -> Result<(), QueryError> {
    if name.is_empty() {
        Err(QueryError::InvalidParameterName)
    } else {
        Ok(())
    }
}

/// One step below a typed parameter's name: an array index or a declared
/// object field.
#[derive(Clone, Copy)]
enum PathSegment<'t> {
    Index(usize),
    Field(&'t str),
}

/// A parameter's path below its name: one segment per declared array or
/// object level. It renders (`name[3].created_at`) only when an error reports
/// it, so accepting a large parameter formats no paths.
#[derive(Clone, Copy)]
struct ParamPath<'p> {
    name: &'p str,
    segments: &'p [PathSegment<'p>],
}

impl std::fmt::Display for ParamPath<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name)?;
        self.segments.iter().try_for_each(|segment| match segment {
            PathSegment::Index(index) => write!(f, "[{index}]"),
            PathSegment::Field(field) => write!(f, ".{field}"),
        })
    }
}

/// Validate a parameter value with an explicit stack, so neither its size nor
/// its nesting reaches the call stack. Nesting is bounded in JSON levels of
/// the request body: [`PARAMETER_JSON_DEPTH`], the `levels_above` arrays and
/// objects the value already sits in (inside a typed parameter), and one for
/// each array or object on the way down. Every parameter a request holds has
/// passed this check, so [`QueryRequest::check_nesting`] need not walk them.
///
/// The walk visits values in document order and keeps one frame per open
/// array or object, holding its remaining children and the key or index of
/// the child being visited. An error renders its path from those frames, so
/// a valid value costs no path formatting and the stack stays as deep as the
/// value rather than as wide.
fn validate_json_value(
    value: &QueryValue,
    path: impl std::fmt::Display,
    levels_above: usize,
) -> Result<(), QueryError> {
    enum Children<'a> {
        Array(std::iter::Enumerate<std::slice::Iter<'a, QueryValue>>),
        Object(std::collections::btree_map::Iter<'a, String, QueryValue>),
    }
    #[derive(Clone, Copy)]
    enum Segment<'a> {
        Index(usize),
        Key(&'a str),
    }
    struct Frame<'a> {
        children: Children<'a>,
        visiting: Option<Segment<'a>>,
    }
    let render = |frames: &[Frame<'_>]| {
        frames.iter().filter_map(|frame| frame.visiting).fold(
            path.to_string(),
            |mut rendered, segment| {
                match segment {
                    Segment::Index(index) => rendered.push_str(&format!("[{index}]")),
                    Segment::Key(name) => {
                        rendered.push('.');
                        rendered.push_str(name);
                    }
                }
                rendered
            },
        )
    };
    let mut frames = Vec::<Frame<'_>>::new();
    let mut visit = value;
    loop {
        // Every open frame is an ancestor of `visit`, and an array or object
        // opens one more JSON level.
        if matches!(visit, QueryValue::Array(_) | QueryValue::Object(_))
            && PARAMETER_JSON_DEPTH + levels_above + frames.len() + 1 > MAX_REQUEST_JSON_DEPTH
        {
            return Err(QueryError::NestingTooDeep {
                path: render(&frames),
                maximum: MAX_REQUEST_JSON_DEPTH,
            });
        }
        match visit {
            QueryValue::F64(value) if !value.is_finite() => {
                return Err(QueryError::ParameterTypeMismatch {
                    path: render(&frames),
                    expected: QueryParamType::Value,
                    actual: "non-finite f64",
                });
            }
            QueryValue::F32(value) if !value.is_finite() => {
                return Err(QueryError::ParameterTypeMismatch {
                    path: render(&frames),
                    expected: QueryParamType::Value,
                    actual: "non-finite f32",
                });
            }
            QueryValue::Array(values) => frames.push(Frame {
                children: Children::Array(values.iter().enumerate()),
                visiting: None,
            }),
            QueryValue::Object(values) => frames.push(Frame {
                children: Children::Object(values.iter()),
                visiting: None,
            }),
            QueryValue::Null
            | QueryValue::Bool(_)
            | QueryValue::I64(_)
            | QueryValue::F64(_)
            | QueryValue::F32(_)
            | QueryValue::DateTime(_)
            | QueryValue::String(_) => {}
        }
        // Move to the next value in document order, closing finished frames.
        visit = loop {
            let Some(frame) = frames.last_mut() else {
                return Ok(());
            };
            let next = match &mut frame.children {
                Children::Array(values) => values
                    .next()
                    .map(|(index, value)| (Segment::Index(index), value)),
                Children::Object(values) => values
                    .next()
                    .map(|(name, value)| (Segment::Key(name.as_str()), value)),
            };
            let Some((segment, value)) = next else {
                frames.pop();
                continue;
            };
            frame.visiting = Some(segment);
            break value;
        };
    }
}

/// Normalize a typed parameter to its declared schema. The declared type
/// bounds the recursion, so its depth is checked once here rather than at
/// every element.
///
/// The declaration is bounded in JSON levels of the request body, like the
/// value: `{"array": ...}` and `{"nullable": ...}` open one level each and
/// `{"object": {"<field>": ...}}` two, under [`PARAMETER_JSON_DEPTH`].
fn normalize_typed_value(
    ty: &QueryParamType,
    value: QueryValue,
    name: &str,
) -> Result<QueryValue, QueryError> {
    // Normalization recurses once per array, nullable or object level of the
    // declared type. The depth walk keeps an explicit stack, so a deep or
    // wide declaration never reaches the call stack before it is rejected.
    let mut type_depth = PARAMETER_JSON_DEPTH;
    let mut pending = vec![(ty, PARAMETER_JSON_DEPTH)];
    while let Some((ty, depth)) = pending.pop() {
        type_depth = type_depth.max(depth);
        if type_depth > MAX_REQUEST_JSON_DEPTH {
            return Err(QueryError::NestingTooDeep {
                path: name.to_owned(),
                maximum: MAX_REQUEST_JSON_DEPTH,
            });
        }
        match ty {
            QueryParamType::Array(inner) | QueryParamType::Nullable(inner) => {
                pending.push((inner, depth + 1));
            }
            QueryParamType::Record(fields) => {
                pending.extend(fields.iter().map(|(_, ty)| (ty, depth + 2)));
            }
            QueryParamType::Bool
            | QueryParamType::I64
            | QueryParamType::F64
            | QueryParamType::F32
            | QueryParamType::String
            | QueryParamType::DateTime
            | QueryParamType::Bytes
            | QueryParamType::Value
            | QueryParamType::Object => {}
        }
    }
    normalize_typed_value_at(
        ty,
        value,
        name,
        &mut Vec::with_capacity(type_depth - PARAMETER_JSON_DEPTH),
    )
}

/// [`normalize_typed_value`] below `segments`, the array positions and
/// object fields leading to `value`, which render into a path only when an
/// error reports one.
fn normalize_typed_value_at<'t>(
    ty: &'t QueryParamType,
    value: QueryValue,
    name: &str,
    segments: &mut Vec<PathSegment<'t>>,
) -> Result<QueryValue, QueryError> {
    let path = |segments: &[PathSegment<'_>]| ParamPath { name, segments }.to_string();
    let actual = query_value_kind(&value);
    match (ty, value) {
        (QueryParamType::Bool, value @ QueryValue::Bool(_))
        | (QueryParamType::I64, value @ QueryValue::I64(_))
        | (QueryParamType::String, value @ QueryValue::String(_)) => Ok(value),
        (QueryParamType::F64, QueryValue::F64(value)) if value.is_finite() => {
            Ok(QueryValue::F64(value))
        }
        (QueryParamType::F64, QueryValue::F32(value)) if value.is_finite() => {
            Ok(QueryValue::F64(value.into()))
        }
        (QueryParamType::F64, QueryValue::I64(value)) => Ok(QueryValue::F64(value as f64)),
        (QueryParamType::F32, QueryValue::F32(value)) if value.is_finite() => {
            Ok(QueryValue::F32(value))
        }
        (QueryParamType::F32, QueryValue::F64(value))
            if value.is_finite()
                && value >= f64::from(f32::MIN)
                && value <= f64::from(f32::MAX) =>
        {
            Ok(QueryValue::F32(value as f32))
        }
        (QueryParamType::F32, QueryValue::I64(value)) => Ok(QueryValue::F32(value as f32)),
        // Sub-millisecond digits truncate: stored datetimes are UTC epoch
        // milliseconds, the precision every SDK already sends.
        (QueryParamType::DateTime, QueryValue::String(datetime)) => {
            crate::value::DateTime::parse_rfc3339(&datetime)
                .map(|datetime| QueryValue::DateTime(datetime.millis()))
                .map_err(|_| QueryError::ParameterTypeMismatch {
                    path: path(segments),
                    expected: QueryParamType::DateTime,
                    actual,
                })
        }
        (QueryParamType::DateTime, value @ QueryValue::DateTime(_)) => Ok(value),
        (QueryParamType::Nullable(_), QueryValue::Null) => Ok(QueryValue::Null),
        // Not a nesting level: the inner type describes this same value.
        (QueryParamType::Nullable(inner), value) => {
            normalize_typed_value_at(inner, value, name, segments)
        }
        (QueryParamType::Value, value)
        | (QueryParamType::Object, value @ QueryValue::Object(_)) => {
            validate_json_value(&value, ParamPath { name, segments }, segments.len())?;
            Ok(value)
        }
        (QueryParamType::Record(fields), QueryValue::Object(mut values)) => {
            // A field declared nullable may be omitted and stays absent; any
            // other declared field must be present, and nothing undeclared
            // may be. Equal name lists, the usual bulk row, need no lookups.
            if !values
                .keys()
                .map(String::as_str)
                .eq(fields.iter().map(|(field, _)| field))
            {
                let missing_fields = fields
                    .iter()
                    .filter(|(field, ty)| {
                        !matches!(ty, QueryParamType::Nullable(_)) && !values.contains_key(*field)
                    })
                    .map(|(field, _)| field.to_owned())
                    .collect::<Vec<_>>();
                let extra_fields = values
                    .keys()
                    .filter(|field| fields.get(field).is_none())
                    .cloned()
                    .collect::<Vec<_>>();
                if !missing_fields.is_empty() || !extra_fields.is_empty() {
                    return Err(QueryError::ObjectFieldMismatch {
                        path: path(segments),
                        missing_fields,
                        extra_fields,
                    });
                }
            }
            // Both maps order their names the same way and every value is
            // declared, so one merge pass pairs each value with its
            // declaration, skipping omitted fields. Normalized in place, so a
            // bulk row keeps its map allocation.
            let mut declared = fields.iter();
            values.iter_mut().try_for_each(|(field, value)| {
                let (field, ty) = declared
                    .find(|(declared, _)| *declared == field.as_str())
                    .expect("every value field was checked to be declared");
                segments.push(PathSegment::Field(field));
                let normalized = normalize_typed_value_at(
                    ty,
                    std::mem::replace(value, QueryValue::Null),
                    name,
                    segments,
                );
                segments.pop();
                *value = normalized?;
                Ok::<_, QueryError>(())
            })?;
            Ok(QueryValue::Object(values))
        }
        (QueryParamType::Array(inner), QueryValue::Array(values)) => values
            .into_iter()
            .enumerate()
            .map(|(index, value)| {
                segments.push(PathSegment::Index(index));
                let normalized = normalize_typed_value_at(inner, value, name, segments);
                segments.pop();
                normalized
            })
            .collect::<Result<Vec<_>, _>>()
            .map(QueryValue::Array),
        (QueryParamType::Bytes, _) => Err(QueryError::unsupported_bytes(path(segments))),
        (expected, _) => Err(QueryError::ParameterTypeMismatch {
            path: path(segments),
            expected: expected.clone(),
            actual,
        }),
    }
}

fn query_value_kind(value: &QueryValue) -> &'static str {
    match value {
        QueryValue::Null => "null",
        QueryValue::Bool(_) => "bool",
        QueryValue::I64(_) => "i64",
        QueryValue::F64(_) => "f64",
        QueryValue::F32(_) => "f32",
        QueryValue::DateTime(_) => "date_time",
        QueryValue::String(_) => "string",
        QueryValue::Array(_) => "array",
        QueryValue::Object(_) => "object",
    }
}

#[cfg(test)]
mod validation_oracle;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{read_batch, write_batch};

    /// Each `f32` is written in its shortest form: widened to `f64` digits, a
    /// batch of 1,100 embeddings of 768 values grew past the 16 MiB body
    /// limit while decoding to the same vectors.
    #[test]
    fn requests_write_f32_values_in_their_shortest_form() {
        let request = |embedding: Vec<f32>| {
            QueryRequest::write(write_batch().var_as(
                "doc",
                crate::traversal::g().add_n(
                    "Doc",
                    vec![("embedding", PropertyValue::F32Array(embedding))],
                ),
            ))
        };
        let small = request(vec![0.9, 0.1, -0.25, 1.0e-3]);
        let json = small.to_json_string().unwrap();
        assert!(json.contains("[0.9,0.1,-0.25,0.001]"), "{json}");
        assert_eq!(
            QueryRequest::from_json_slice(json.as_bytes()).unwrap(),
            small
        );

        // Four-decimal values take at most eight bytes each with a separator,
        // where widened ones took about twenty.
        let embedding = (0..768_i32)
            .map(|index| {
                let ten_thousandths = i16::try_from(index * 37 % 19_999 - 9_999).unwrap();
                f32::from(ten_thousandths) / 10_000.0
            })
            .collect::<Vec<_>>();
        let bulk = request(embedding).to_json_bytes().unwrap();
        assert!(bulk.len() < 768 * 8 + 200, "{} bytes", bulk.len());
    }

    #[test]
    fn built_requests_and_parameters_are_bounded_without_recursion() {
        use crate::expr::Predicate;
        let request = |depth: usize| {
            let predicate =
                (0..depth).fold(Predicate::eq("a", 1_i64), |inner, _| Predicate::not(inner));
            QueryRequest::read(
                read_batch()
                    .var_as("x", crate::traversal::g().n_where(predicate))
                    .returning(["x"]),
            )
        };
        assert!(request(200).check_nesting().is_ok());
        assert!(matches!(
            request(300).check_nesting(),
            Err(QueryError::NestingTooDeep { maximum, .. }) if maximum == MAX_REQUEST_JSON_DEPTH
        ));

        // `arrays` JSON levels below the parameter envelope.
        let value = |arrays: usize| {
            (1..arrays).fold(QueryValue::Array(Vec::new()), |inner, _| {
                QueryValue::Array(vec![inner])
            })
        };
        let deepest = MAX_REQUEST_JSON_DEPTH - PARAMETER_JSON_DEPTH;
        let mut request = QueryRequest::read(read_batch());
        request
            .try_insert_untyped_parameter("fits", value(deepest))
            .unwrap();
        assert!(request.check_nesting().is_ok());
        assert!(matches!(
            request.try_insert_untyped_parameter("deep", value(deepest + 1)),
            Err(QueryError::NestingTooDeep { path, .. }) if path.starts_with("deep")
        ));
        // Validation is iterative, so a value far past the limit is rejected
        // rather than walked.
        assert!(matches!(
            request.try_insert_untyped_parameter("deeper", value(5_000)),
            Err(QueryError::NestingTooDeep { .. })
        ));
        let ty = (0..=deepest).fold(QueryParamType::Bool, |inner, _| {
            QueryParamType::Array(Box::new(inner))
        });
        assert!(matches!(
            QueryRequest::read(read_batch()).try_insert_typed_parameter(
                "typed",
                ty,
                QueryValue::Array(Vec::new())
            ),
            Err(QueryError::NestingTooDeep { .. })
        ));
    }

    /// A typed parameter's declared array levels count toward the nesting
    /// bound of the values inside them, so every parameter a request holds is
    /// bounded when inserted and `check_nesting` need not walk parameters.
    #[test]
    fn typed_array_levels_count_toward_the_nesting_bound() {
        let declared = |levels: usize| {
            (0..levels).fold(QueryParamType::Value, |inner, _| {
                QueryParamType::Array(Box::new(inner))
            })
        };
        let nested = |levels: usize, leaf: QueryValue| {
            (0..levels).fold(leaf, |inner, _| QueryValue::Array(vec![inner]))
        };
        // 100 declared levels around 153 more arrays reach the limit exactly:
        // 2 envelope levels and 253 arrays.
        let at_limit = typed(declared(100), nested(100, nested(153, QueryValue::Null)))
            .expect("a parameter at the limit is accepted");
        assert!(at_limit.check_nesting().is_ok());
        assert!(matches!(
            typed(declared(100), nested(100, nested(154, QueryValue::Null))),
            Err(QueryError::NestingTooDeep { path, maximum })
                if maximum == MAX_REQUEST_JSON_DEPTH && path.starts_with("value[0][0]")
        ));
    }

    /// A request at the in-memory bound parses back to itself.
    #[track_caller]
    fn assert_parses(request: &QueryRequest) {
        let json = request.to_json_string().unwrap();
        assert_eq!(
            &QueryRequest::from_json_slice(json.as_bytes()).expect("a request at the bound parses"),
            request
        );
    }

    /// Building a parameter and parsing one count the same unit, JSON levels
    /// of the request body, so every parameter that builds also parses and
    /// one level more fails both, for values and for each kind of declared
    /// level. A declared object is two levels (`{"object": {...}}`) and its
    /// value one.
    ///
    /// Unoptimized builds spend about 24 KiB of parser stack per level, so
    /// the requests at the limit build, serialize and parse on a larger stack.
    #[test]
    fn parameters_build_and_parse_within_the_same_json_depth() {
        std::thread::Builder::new()
            .stack_size(64 << 20)
            .spawn(parameters_at_the_json_depth_limit)
            .unwrap()
            .join()
            .unwrap();
    }

    fn parameters_at_the_json_depth_limit() {
        let deepest = MAX_REQUEST_JSON_DEPTH - PARAMETER_JSON_DEPTH;
        let arrays = |levels: usize| {
            (0..levels).fold(QueryValue::I64(1), |inner, _| {
                QueryValue::Array(vec![inner])
            })
        };
        let objects = |levels: usize| {
            (0..levels).fold(QueryValue::I64(1), |inner, _| object(vec![("k", inner)]))
        };
        let array_types = |levels: usize| {
            (0..levels).fold(QueryParamType::I64, |inner, _| {
                QueryParamType::Array(Box::new(inner))
            })
        };
        let record_types = |levels: usize| {
            (0..levels).fold(QueryParamType::I64, |inner, _| record(vec![("k", inner)]))
        };
        let nullable_types =
            |levels: usize| (0..levels).fold(QueryParamType::I64, |inner, _| nullable(inner));
        let value_records = |levels: usize| {
            (0..levels).fold(QueryParamType::Value, |inner, _| record(vec![("k", inner)]))
        };
        // Each case at the limit, and one level past it.
        let cases = [
            (
                "untyped arrays",
                (None, arrays(deepest)),
                (None, arrays(deepest + 1)),
            ),
            (
                "untyped objects",
                (None, objects(deepest)),
                (None, objects(deepest + 1)),
            ),
            (
                "typed arrays",
                (Some(array_types(deepest)), arrays(deepest)),
                (Some(array_types(deepest + 1)), arrays(deepest + 1)),
            ),
            (
                "typed records",
                (Some(record_types(deepest / 2)), objects(deepest / 2)),
                (
                    Some(record_types(deepest / 2 + 1)),
                    objects(deepest / 2 + 1),
                ),
            ),
            (
                "typed nullables",
                (Some(nullable_types(deepest)), QueryValue::I64(1)),
                (Some(nullable_types(deepest + 1)), QueryValue::I64(1)),
            ),
            (
                "a value under typed records",
                (Some(value_records(50)), objects(deepest)),
                (Some(value_records(50)), objects(deepest + 1)),
            ),
        ];
        let build = |(ty, value): &(Option<QueryParamType>, QueryValue)| {
            let mut request = QueryRequest::read(read_batch());
            match ty {
                Some(ty) => request.try_insert_typed_parameter("value", ty.clone(), value.clone()),
                None => request.try_insert_untyped_parameter("value", value.clone()),
            }
            .map(|()| request)
        };
        for (case, at_limit, past) in cases {
            assert_parses(
                &build(&at_limit)
                    .unwrap_or_else(|error| panic!("{case} at the limit builds: {error}")),
            );
            assert!(
                matches!(
                    build(&past),
                    Err(QueryError::NestingTooDeep { maximum, .. })
                        if maximum == MAX_REQUEST_JSON_DEPTH
                ),
                "{case} one level past the limit does not build"
            );
            // The same request written by hand fails to parse.
            let (ty, value) = past;
            let types =
                ty.map(|ty| format!(r#"{{"value":{}}}"#, serde_json::to_string(&ty).unwrap()));
            let json = read_wire(
                &format!(r#"{{"value":{}}}"#, serde_json::to_string(&value).unwrap()),
                types.as_deref(),
            );
            assert!(
                QueryRequest::from_json_slice(json.as_bytes())
                    .unwrap_err()
                    .to_string()
                    .contains("nesting"),
                "{case} one level past the limit does not parse"
            );
        }
    }

    #[test]
    fn request_json_nesting_is_bounded_before_parsing() {
        // An unclosed value far deeper than any stack could skip recursively
        // fails the scan before the parser sees it.
        assert!(QueryRequest::from_json_slice(
            format!("{{\"x\":{}", "[".repeat(100_000)).as_bytes()
        )
        .unwrap_err()
        .to_string()
        .contains("nesting"));
        let depth = |levels: usize| {
            format!(
                "{{\"x\":{}{}}}",
                "[".repeat(levels - 1),
                "]".repeat(levels - 1)
            )
        };
        assert!(
            check_json_depth::<simd_json::Error>(depth(MAX_REQUEST_JSON_DEPTH).as_bytes()).is_ok()
        );
        assert!(
            check_json_depth::<simd_json::Error>(depth(MAX_REQUEST_JSON_DEPTH + 1).as_bytes())
                .is_err()
        );
        // Brackets and escaped quotes inside strings are not structure.
        assert!(check_json_depth::<simd_json::Error>(
            format!("{{\"x\":\"\\\"{}\"}}", "[".repeat(1_000)).as_bytes()
        )
        .is_ok());
        // Word skipping agrees with a byte-at-a-time scan, with quotes,
        // escapes and brackets at every offset around word boundaries.
        let oracle = |bytes: &[u8]| {
            bytes
                .iter()
                .try_fold((0_usize, false, false), |state, &byte| {
                    match (state, byte) {
                        ((depth, true, true), _) => Some((depth, true, false)),
                        ((depth, true, false), b'\\') => Some((depth, true, true)),
                        ((depth, true, false), b'"') => Some((depth, false, false)),
                        ((depth, true, false), _) => Some((depth, true, false)),
                        ((depth, false, _), b'"') => Some((depth, true, false)),
                        ((depth, false, _), b'[' | b'{') => {
                            (depth < MAX_REQUEST_JSON_DEPTH).then_some((depth + 1, false, false))
                        }
                        ((depth, false, _), b']' | b'}') => {
                            Some((depth.saturating_sub(1), false, false))
                        }
                        ((depth, false, _), _) => Some((depth, false, false)),
                    }
                })
                .is_some()
        };
        let fragments: [&[u8]; 12] = [
            b"[",
            b"]",
            b"{",
            b"}",
            b"\"",
            b"\\",
            b"\\\"",
            b"|",
            b"abcdefgh",
            b"1,",
            b"[[",
            b"]]",
        ];
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        for case in 0..4_000 {
            // Every case has enough brackets to reach the full scan.
            let mut body = b"[".repeat(250 + case % 8);
            for _ in 0..(case % 97) {
                seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                body.extend_from_slice(fragments[(seed >> 33) as usize % fragments.len()]);
            }
            assert_eq!(
                check_json_depth::<simd_json::Error>(&body).is_ok(),
                oracle(&body),
                "{:?}",
                String::from_utf8_lossy(&body)
            );
        }
        // Many shallow siblings pass the full scan.
        assert!(check_json_depth::<simd_json::Error>(
            format!("{{\"x\":[{}[]]}}", "[],".repeat(1_000)).as_bytes()
        )
        .is_ok());
        let request = QueryRequest::read(read_batch());
        assert_eq!(
            QueryRequest::from_json_slice(&simd_json::to_vec(&request).unwrap()).unwrap(),
            request
        );
    }

    // Test-only allocator observation delegates unchanged operations to
    // System. Production code continues to deny unsafe code.
    #[allow(unsafe_code)]
    mod heap {
        struct PeakHeap;

        #[global_allocator]
        static PEAK_HEAP: PeakHeap = PeakHeap;

        thread_local! {
            /// Heap bytes this thread holds since the last reset, and their peak.
            pub(super) static HEAP: std::cell::Cell<(isize, isize)> =
                const { std::cell::Cell::new((0, 0)) };
        }

        // SAFETY: Both methods forward their arguments unchanged to `System`.
        // The bookkeeping touches only a const-initialized thread local, which
        // never allocates; the default `realloc` and `alloc_zeroed` route
        // through these methods.
        unsafe impl std::alloc::GlobalAlloc for PeakHeap {
            unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
                let _ = HEAP.try_with(|heap| {
                    let (live, peak) = heap.get();
                    let live = live + layout.size() as isize;
                    heap.set((live, peak.max(live)));
                });
                // SAFETY: The caller upholds `GlobalAlloc::alloc`'s contract.
                unsafe { std::alloc::System.alloc(layout) }
            }

            unsafe fn dealloc(&self, pointer: *mut u8, layout: std::alloc::Layout) {
                let _ = HEAP.try_with(|heap| {
                    let (live, peak) = heap.get();
                    heap.set((live - layout.size() as isize, peak));
                });
                // SAFETY: `pointer` and `layout` still identify a `System` allocation.
                unsafe { std::alloc::System.dealloc(pointer, layout) }
            }
        }
    }

    #[test]
    fn query_values_parse_every_json_shape_as_the_untagged_derive_did() {
        let object = |entries: Vec<(&str, QueryValue)>| {
            QueryValue::Object(
                entries
                    .into_iter()
                    .map(|(name, value)| (name.to_owned(), value))
                    .collect(),
            )
        };
        let cases = [
            ("null", QueryValue::Null),
            ("true", QueryValue::Bool(true)),
            ("false", QueryValue::Bool(false)),
            ("0", QueryValue::I64(0)),
            ("-1", QueryValue::I64(-1)),
            ("9223372036854775807", QueryValue::I64(i64::MAX)),
            ("-9223372036854775808", QueryValue::I64(i64::MIN)),
            // Integers past i64 were F64, the next variant the derive tried.
            ("9223372036854775808", QueryValue::F64(2_f64.powi(63))),
            ("18446744073709551615", QueryValue::F64(u64::MAX as f64)),
            ("-9223372036854775809", QueryValue::F64(i64::MIN as f64)),
            ("1.0", QueryValue::F64(1.0)),
            ("-0.25", QueryValue::F64(-0.25)),
            ("1e3", QueryValue::F64(1_000.0)),
            (r#""""#, QueryValue::String(String::new())),
            (r#""plain""#, QueryValue::String("plain".to_owned())),
            (
                r#""q\"b\\s\/n\nt\tu\u00e9\ud83d\ude00""#,
                QueryValue::String("q\"b\\s/n\nt\tu\u{e9}\u{1f600}".to_owned()),
            ),
            ("[]", QueryValue::Array(Vec::new())),
            ("{}", QueryValue::Object(BTreeMap::new())),
            (
                r#"[1, [true, null, []], {"k": "v\n"}, 2.5]"#,
                QueryValue::Array(vec![
                    QueryValue::I64(1),
                    QueryValue::Array(vec![
                        QueryValue::Bool(true),
                        QueryValue::Null,
                        QueryValue::Array(Vec::new()),
                    ]),
                    object(vec![("k", QueryValue::String("v\n".to_owned()))]),
                    QueryValue::F64(2.5),
                ]),
            ),
            (
                r#"{"b": {"": [{}], "c": -3}, "a": null}"#,
                object(vec![
                    ("a", QueryValue::Null),
                    (
                        "b",
                        object(vec![
                            ("", QueryValue::Array(vec![object(Vec::new())])),
                            ("c", QueryValue::I64(-3)),
                        ]),
                    ),
                ]),
            ),
            // A repeated key keeps its last value, at every level.
            (
                r#"{"k": 1, "o": {"x": "first", "x": ["second"]}, "k": 2}"#,
                object(vec![
                    ("k", QueryValue::I64(2)),
                    (
                        "o",
                        object(vec![(
                            "x",
                            QueryValue::Array(vec![QueryValue::String("second".to_owned())]),
                        )]),
                    ),
                ]),
            ),
        ];

        for (json, expected) in cases {
            assert_eq!(
                simd_json::from_reader::<_, QueryValue>(json.as_bytes()).unwrap(),
                expected,
                "simd-json: {json}"
            );
            assert_eq!(
                serde_json::from_str::<QueryValue>(json).unwrap(),
                expected,
                "serde_json: {json}"
            );
            assert_eq!(
                serde_json::from_value::<QueryValue>(serde_json::from_str(json).unwrap()).unwrap(),
                expected,
                "serde_json::Value: {json}"
            );
            let serialized = simd_json::to_string(&expected).unwrap();
            assert_eq!(
                simd_json::from_reader::<_, QueryValue>(serialized.as_bytes()).unwrap(),
                expected,
                "round trip: {serialized}"
            );
        }

        for invalid in ["", "[1,", r#"{"k"}"#, "nul", r#""\x""#] {
            assert!(
                simd_json::from_reader::<_, QueryValue>(invalid.as_bytes()).is_err(),
                "{invalid}"
            );
            assert!(
                serde_json::from_str::<QueryValue>(invalid).is_err(),
                "{invalid}"
            );
        }
    }

    /// Debug builds spend about 24 KiB of parser stack per nesting level, more
    /// than a test thread's stack allows at this depth, so this parses on its
    /// own thread with a larger stack.
    #[test]
    fn deeply_nested_escaped_strings_parse_without_a_copy_per_level() {
        // Unoptimized aarch64 Linux builds need more than the default 2 MiB
        // test stack for 40 levels of the parser's frames (an optimized
        // build needs a fraction). The heap counter is per thread, so the
        // whole measurement runs on the larger stack.
        std::thread::Builder::new()
            .stack_size(8 << 20)
            .spawn(|| {
                const DEPTH: usize = 40;
                const LEN: usize = 1 << 20;
                // The escape makes the parser hand over an owned copy of the string.
                let body = read_wire(
                    &format!(
                        r#"{{"p":{}"{}\n"{}}}"#,
                        "[".repeat(DEPTH),
                        "a".repeat(LEN),
                        "]".repeat(DEPTH)
                    ),
                    None,
                );

                heap::HEAP.with(|heap| heap.set((0, 0)));
                let request = QueryRequest::from_json_slice(body.as_bytes()).unwrap();
                let peak = heap::HEAP.with(std::cell::Cell::get).1;

                let innermost = (0..DEPTH).try_fold(
                    &request.parameters().unwrap()["p"],
                    |value, _| match value {
                        QueryValue::Array(values) => values.first(),
                        _ => None,
                    },
                );
                assert!(matches!(
                    innermost,
                    Some(QueryValue::String(text)) if text.len() == LEN + 1 && text.ends_with('\n')
                ));
                // Parser scratch and the owned string take about 3x the string. The
                // derived untagged impl held a copy per level: about 40x here.
                assert!(
                    peak < (8 * LEN) as isize,
                    "parsing peaked at {peak} heap bytes"
                );
            })
            .expect("test thread spawns")
            .join()
            .expect("nested strings parse within the larger stack");
    }

    fn typed(ty: QueryParamType, value: QueryValue) -> Result<QueryRequest, QueryError> {
        QueryRequest::read(read_batch()).with_typed_parameter("value", ty, value)
    }

    #[test]
    fn query_values_convert_losslessly_to_property_values() {
        let value = QueryValue::Object(BTreeMap::from([
            (
                "array".to_owned(),
                QueryValue::Array(vec![QueryValue::Null, QueryValue::Bool(true)]),
            ),
            ("f32".to_owned(), QueryValue::F32(1.25)),
            ("f64".to_owned(), QueryValue::F64(2.5)),
            ("i64".to_owned(), QueryValue::I64(3)),
            ("string".to_owned(), QueryValue::String("value".to_owned())),
        ]));

        assert_eq!(
            PropertyValue::from(&value),
            PropertyValue::object([
                (
                    "array",
                    PropertyValue::array([PropertyValue::Null, PropertyValue::Bool(true)]),
                ),
                ("f32", PropertyValue::F32(1.25)),
                ("f64", PropertyValue::F64(2.5)),
                ("i64", PropertyValue::I64(3)),
                ("string", PropertyValue::String("value".to_owned())),
            ])
        );
    }

    fn read_wire(parameters: &str, parameter_types: Option<&str>) -> String {
        let parameter_types = parameter_types
            .map(|types| format!(r#","parameter_types":{types}"#))
            .unwrap_or_default();
        format!(
            r#"{{"request_type":"read","query_name":null,"query":{{"read":{{"entries":[],"returns":[]}}}},"parameters":{parameters}{parameter_types}}}"#
        )
    }

    #[test]
    fn request_serde_accepts_matching_tags_and_rejects_both_disagreements() {
        let read = QueryRequest::read(read_batch())
            .to_json_string()
            .expect("read request should serialize");
        let write = QueryRequest::write(write_batch())
            .to_json_string()
            .expect("write request should serialize");

        let parsed_read = simd_json::from_reader::<_, QueryRequest>(read.as_bytes())
            .expect("read/read should deserialize");
        let parsed_write = simd_json::from_reader::<_, QueryRequest>(write.as_bytes())
            .expect("write/write should deserialize");
        assert_eq!(parsed_read.request_type(), QueryRequestType::Read);
        assert_eq!(parsed_write.request_type(), QueryRequestType::Write);

        let read_tagged_write =
            write.replacen(r#""request_type":"write""#, r#""request_type":"read""#, 1);
        let write_tagged_read =
            read.replacen(r#""request_type":"read""#, r#""request_type":"write""#, 1);
        assert!(simd_json::from_reader::<_, QueryRequest>(read_tagged_write.as_bytes()).is_err());
        assert!(simd_json::from_reader::<_, QueryRequest>(write_tagged_read.as_bytes()).is_err());
    }

    #[test]
    fn search_consistency_round_trips_and_rejects_eventual_writes() {
        let strong = QueryRequest::read(read_batch())
            .to_json_string()
            .expect("strong read should serialize");
        assert!(!strong.contains("search_consistency"));
        assert_eq!(
            simd_json::from_reader::<_, QueryRequest>(strong.as_bytes())
                .expect("absent consistency is strong")
                .search_consistency(),
            SearchConsistency::Strong
        );

        let eventual = QueryRequest::read(read_batch())
            .with_search_consistency(SearchConsistency::Eventual)
            .expect("reads accept eventual search");
        let wire = eventual
            .to_json_string()
            .expect("eventual read should serialize");
        assert!(wire.contains(r#""search_consistency":"eventual""#));
        assert_eq!(
            simd_json::from_reader::<_, QueryRequest>(wire.as_bytes())
                .expect("eventual read round-trips"),
            eventual
        );

        let explicit_strong = format!(
            "{},\"search_consistency\":\"strong\"}}",
            &strong[..strong.len() - 1]
        );
        assert_eq!(
            simd_json::from_reader::<_, QueryRequest>(explicit_strong.as_bytes())
                .expect("explicit strong is accepted")
                .search_consistency(),
            SearchConsistency::Strong
        );
        let unknown = format!(
            "{},\"search_consistency\":\"sometimes\"}}",
            &strong[..strong.len() - 1]
        );
        assert!(simd_json::from_reader::<_, QueryRequest>(unknown.as_bytes()).is_err());

        let write = QueryRequest::write(write_batch());
        assert!(matches!(
            write
                .clone()
                .with_search_consistency(SearchConsistency::Eventual),
            Err(QueryError::EventualWriteSearchConsistency)
        ));
        let write_wire = write.to_json_string().expect("write should serialize");
        let eventual_write = format!(
            "{},\"search_consistency\":\"eventual\"}}",
            &write_wire[..write_wire.len() - 1]
        );
        let error = simd_json::from_reader::<_, QueryRequest>(eventual_write.as_bytes())
            .expect_err("eventual writes are rejected on the wire");
        assert!(error.to_string().contains("only valid for read requests"));
        let strong_write = format!(
            "{},\"search_consistency\":\"strong\"}}",
            &write_wire[..write_wire.len() - 1]
        );
        assert!(simd_json::from_reader::<_, QueryRequest>(strong_write.as_bytes()).is_ok());
    }

    #[test]
    fn published_openapi_examples_are_valid_query_requests() {
        let specification = simd_json::from_reader::<_, simd_json::OwnedValue>(
            (include_str!("../../../docs/openapi.json")).as_bytes(),
        )
        .expect("published OpenAPI document is valid JSON");
        let examples = &specification["paths"]["/v2/query"]["post"]["requestBody"]["content"]
            ["application/json"]["examples"];

        for (name, expected_type) in [
            ("read", QueryRequestType::Read),
            ("write", QueryRequestType::Write),
        ] {
            let example = simd_json::to_string(&examples[name]["value"])
                .expect("OpenAPI query example is serializable");
            let request = simd_json::from_reader::<_, QueryRequest>(example.as_bytes())
                .unwrap_or_else(|error| panic!("OpenAPI {name} example is invalid: {error}"));
            assert_eq!(request.request_type(), expected_type);
        }
    }

    /// Every code group on the hybrid search guide ends in a JSON request that
    /// both the owned and the arena parser accept, so the page cannot drift
    /// from the wire format.
    #[test]
    fn hybrid_search_guide_json_examples_are_valid_query_requests() {
        let page = include_str!("../../../docs/database/helix-db/query-guides/hybrid-search.mdx");
        let examples: Vec<&str> = page
            .split("```json JSON\n")
            .skip(1)
            .map(|rest| {
                rest.split_once("\n```")
                    .expect("JSON example fence is closed")
                    .0
            })
            .collect();
        assert_eq!(examples.len(), page.matches("<CodeGroup>").count());
        for example in examples {
            let request = QueryRequest::from_json_slice(example.as_bytes())
                .unwrap_or_else(|error| panic!("invalid guide example {example}: {error}"));
            assert_eq!(request.request_type(), QueryRequestType::Read);
            assert!(example.contains("\"hybrid_search_nodes"), "{example}");
            let bump = arena::Bump::new();
            ArenaQueryRequest::from_json_slice(&bump, example.as_bytes())
                .unwrap_or_else(|error| panic!("invalid arena guide example {example}: {error}"));
        }
    }

    #[test]
    fn typed_parameter_schema_matrix_accepts_only_valid_shapes() {
        assert!(typed(QueryParamType::Bool, QueryValue::Bool(true)).is_ok());
        assert!(typed(QueryParamType::Bool, QueryValue::I64(1)).is_err());

        assert!(typed(QueryParamType::I64, QueryValue::I64(i64::MAX)).is_ok());
        assert!(typed(QueryParamType::I64, QueryValue::F64(1.0)).is_err());

        assert!(typed(QueryParamType::F64, QueryValue::F64(1.25)).is_ok());
        let f64_from_f32 = typed(QueryParamType::F64, QueryValue::F32(1.25)).unwrap();
        assert!(matches!(
            f64_from_f32.parameters().unwrap().get("value"),
            Some(QueryValue::F64(value)) if *value == 1.25
        ));
        let f64_from_i64 = typed(QueryParamType::F64, QueryValue::I64(i64::MAX)).unwrap();
        assert!(matches!(
            f64_from_i64.parameters().unwrap().get("value"),
            Some(QueryValue::F64(value)) if *value == i64::MAX as f64
        ));
        assert!(typed(QueryParamType::F64, QueryValue::F64(f64::NAN)).is_err());

        let f32_from_json = typed(QueryParamType::F32, QueryValue::F64(1.25)).unwrap();
        assert!(matches!(
            f32_from_json.parameters().unwrap().get("value"),
            Some(QueryValue::F32(value)) if *value == 1.25
        ));
        let f32_from_i64 = typed(QueryParamType::F32, QueryValue::I64(i64::MIN)).unwrap();
        assert!(matches!(
            f32_from_i64.parameters().unwrap().get("value"),
            Some(QueryValue::F32(value)) if *value == i64::MIN as f32
        ));
        assert!(typed(QueryParamType::F32, QueryValue::F64(f64::MAX)).is_err());
        assert!(typed(QueryParamType::F32, QueryValue::F32(f32::INFINITY)).is_err());

        assert!(typed(QueryParamType::String, QueryValue::String("x".to_owned())).is_ok());
        assert!(typed(QueryParamType::String, QueryValue::Null).is_err());

        let datetime = typed(
            QueryParamType::DateTime,
            QueryValue::String("2026-07-28T12:34:56Z".to_owned()),
        )
        .unwrap();
        assert_eq!(
            datetime.parameters().unwrap().get("value"),
            Some(&QueryValue::DateTime(1_785_242_096_000))
        );
        // Offsets normalize to UTC and sub-millisecond digits truncate, so
        // equal instants become equal values whatever their spelling.
        for spelling in [
            "2026-07-28T21:34:56+09:00",
            "2026-07-28T12:34:56.000Z",
            "2026-07-28T12:34:56.000999Z",
        ] {
            assert_eq!(
                typed(
                    QueryParamType::DateTime,
                    QueryValue::String(spelling.to_owned())
                )
                .unwrap()
                .parameters()
                .unwrap()
                .get("value"),
                Some(&QueryValue::DateTime(1_785_242_096_000)),
                "{spelling}"
            );
        }
        assert_eq!(
            typed(
                QueryParamType::Array(Box::new(QueryParamType::DateTime)),
                QueryValue::Array(vec![QueryValue::String(
                    "1969-12-31T23:59:59.999Z".to_owned()
                )]),
            )
            .unwrap()
            .parameters()
            .unwrap()
            .get("value"),
            Some(&QueryValue::Array(vec![QueryValue::DateTime(-1)]))
        );
        assert!(
            typed(QueryParamType::DateTime, QueryValue::DateTime(0)).is_ok(),
            "normalization is idempotent"
        );
        assert!(typed(QueryParamType::DateTime, QueryValue::I64(0)).is_err());
        assert_eq!(
            serde_json::to_string(&QueryValue::DateTime(1_785_242_096_000)).unwrap(),
            r#""2026-07-28T12:34:56.000Z""#
        );
        assert!(serde_json::to_string(&QueryValue::DateTime(i64::MAX)).is_err());
        assert!(typed(
            QueryParamType::DateTime,
            QueryValue::String("28 July 2026".to_owned()),
        )
        .is_err());

        assert!(matches!(
            typed(QueryParamType::Bytes, QueryValue::String("AQID".to_owned())),
            Err(QueryError::UnsupportedBytesParameter(path)) if path == "value"
        ));

        assert!(typed(
            QueryParamType::Value,
            QueryValue::Array(vec![QueryValue::Object(BTreeMap::from([(
                "nested".to_owned(),
                QueryValue::Null,
            )]))]),
        )
        .is_ok());
        assert!(typed(
            QueryParamType::Value,
            QueryValue::Array(vec![QueryValue::F64(f64::INFINITY)]),
        )
        .is_err());

        assert!(typed(QueryParamType::Object, QueryValue::Object(BTreeMap::new())).is_ok());
        assert!(typed(QueryParamType::Object, QueryValue::Array(Vec::new())).is_err());

        assert!(typed(
            QueryParamType::Array(Box::new(QueryParamType::Bool)),
            QueryValue::Array(vec![QueryValue::Bool(true), QueryValue::Bool(false)]),
        )
        .is_ok());
        assert!(typed(
            QueryParamType::Array(Box::new(QueryParamType::Bool)),
            QueryValue::Array(vec![QueryValue::Bool(true), QueryValue::I64(0)]),
        )
        .is_err());

        let f32_array_from_i64 = typed(
            QueryParamType::Array(Box::new(QueryParamType::F32)),
            QueryValue::Array(vec![
                QueryValue::I64(1),
                QueryValue::I64(0),
                QueryValue::I64(-1),
            ]),
        )
        .unwrap();
        assert!(matches!(
            f32_array_from_i64.parameters().unwrap().get("value"),
            Some(QueryValue::Array(values))
                if values.as_slice() == [
                    QueryValue::F32(1.0),
                    QueryValue::F32(0.0),
                    QueryValue::F32(-1.0),
                ]
        ));
    }

    #[test]
    fn parameter_modes_names_and_duplicate_entries_are_closed() {
        let mut untyped = QueryRequest::read(read_batch());
        untyped
            .try_insert_untyped_parameter("value", QueryValue::Bool(true))
            .unwrap();
        assert!(matches!(
            untyped.try_insert_untyped_parameter("value", QueryValue::Bool(false)),
            Err(QueryError::DuplicateParameterName(name)) if name == "value"
        ));
        assert!(matches!(
            untyped.try_insert_typed_parameter(
                "typed",
                QueryParamType::Bool,
                QueryValue::Bool(true),
            ),
            Err(QueryError::MixedParameterModes)
        ));

        let mut typed = QueryRequest::read(read_batch());
        typed
            .try_insert_typed_parameter("value", QueryParamType::Bool, QueryValue::Bool(true))
            .unwrap();
        assert!(matches!(
            typed.try_insert_typed_parameter(
                "value",
                QueryParamType::Bool,
                QueryValue::Bool(false),
            ),
            Err(QueryError::DuplicateParameterName(name)) if name == "value"
        ));
        assert!(matches!(
            typed.try_insert_untyped_parameter("untyped", QueryValue::Bool(true)),
            Err(QueryError::MixedParameterModes)
        ));

        assert!(matches!(
            QueryRequest::read(read_batch()).with_typed_parameter(
                "",
                QueryParamType::Bool,
                QueryValue::Bool(true),
            ),
            Err(QueryError::InvalidParameterName)
        ));
    }

    #[test]
    fn raw_parameter_dto_rejects_mismatched_empty_and_duplicate_names() {
        let missing_value = read_wire(r#"{}"#, Some(r#"{"value":"bool"}"#));
        let extra_value = read_wire(r#"{"value":true}"#, Some(r#"{}"#));
        let empty_name = read_wire(r#"{"":true}"#, Some(r#"{"":"bool"}"#));
        let duplicate_value = read_wire(
            r#"{"value":true,"value":false}"#,
            Some(r#"{"value":"bool"}"#),
        );
        let duplicate_type = read_wire(
            r#"{"value":true}"#,
            Some(r#"{"value":"bool","value":"bool"}"#),
        );

        for invalid in [
            missing_value,
            extra_value,
            empty_name,
            duplicate_value,
            duplicate_type,
        ] {
            assert!(
                simd_json::from_reader::<_, QueryRequest>(invalid.as_bytes()).is_err(),
                "invalid DTO should be rejected: {invalid}"
            );
        }
    }

    #[test]
    fn raw_f32_is_normalized_and_untyped_parameters_remain_explicit() {
        let raw = read_wire(r#"{"value":1.25}"#, Some(r#"{"value":"f32"}"#));
        let typed = simd_json::from_reader::<_, QueryRequest>(raw.as_bytes())
            .expect("valid typed f32 request");
        assert!(matches!(
            typed.parameters().unwrap().get("value"),
            Some(QueryValue::F32(value)) if *value == 1.25
        ));

        let raw = read_wire(
            r#"{"value":[1,0,-1]}"#,
            Some(r#"{"value":{"array":"f32"}}"#),
        );
        let typed = simd_json::from_reader::<_, QueryRequest>(raw.as_bytes())
            .expect("integer JSON values normalize into a typed f32 array");
        assert!(matches!(
            typed.parameters().unwrap().get("value"),
            Some(QueryValue::Array(values))
                if values.as_slice() == [
                    QueryValue::F32(1.0),
                    QueryValue::F32(0.0),
                    QueryValue::F32(-1.0),
                ]
        ));

        let raw = read_wire(r#"{"value":{"nested":[true,1,"x"]}}"#, None);
        let untyped = simd_json::from_reader::<_, QueryRequest>(raw.as_bytes())
            .expect("valid untyped JSON request");
        assert!(untyped.parameter_types().is_none());
        assert!(matches!(
            untyped.parameters().unwrap().get("value"),
            Some(QueryValue::Object(_))
        ));
    }

    fn record(fields: Vec<(&str, QueryParamType)>) -> QueryParamType {
        QueryParamType::Record(ObjectFields::new(fields).unwrap())
    }

    fn object(fields: Vec<(&str, QueryValue)>) -> QueryValue {
        QueryValue::Object(
            fields
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value))
                .collect(),
        )
    }

    fn rfc3339(value: &str) -> QueryValue {
        QueryValue::String(value.to_owned())
    }

    /// A bulk-import row declaration: a datetime, a nested object with its
    /// own datetime, and an untyped field.
    fn row_type() -> QueryParamType {
        record(vec![
            ("email", QueryParamType::String),
            ("created_at", QueryParamType::DateTime),
            (
                "audit",
                record(vec![
                    ("seen_at", QueryParamType::DateTime),
                    (
                        "tags",
                        QueryParamType::Array(Box::new(QueryParamType::String)),
                    ),
                ]),
            ),
            ("extra", QueryParamType::Value),
        ])
    }

    fn row(email: &str, created_at: &str) -> QueryValue {
        object(vec![
            ("email", rfc3339(email)),
            ("created_at", rfc3339(created_at)),
            (
                "audit",
                object(vec![
                    ("seen_at", rfc3339("2026-06-01T09:00:00+09:00")),
                    (
                        "tags",
                        QueryValue::Array(vec![rfc3339("2026-06-01T00:00:00Z")]),
                    ),
                ]),
            ),
            ("extra", rfc3339("2026-06-01T00:00:00Z")),
        ])
    }

    #[test]
    fn object_fields_normalize_to_their_declared_types_at_every_level() {
        let rows = QueryParamType::Array(Box::new(row_type()));
        let request = typed(
            rows.clone(),
            QueryValue::Array(vec![
                row("a@example.com", "2026-07-28T12:34:56Z"),
                row("b@example.com", "1969-12-31T23:59:59.999Z"),
            ]),
        )
        .unwrap();
        let normalized = |created_at: i64, email: &str| {
            object(vec![
                ("email", rfc3339(email)),
                ("created_at", QueryValue::DateTime(created_at)),
                (
                    "audit",
                    object(vec![
                        ("seen_at", QueryValue::DateTime(1_780_272_000_000)),
                        // A string field keeps RFC3339 text as text, and so does
                        // an untyped `value` field.
                        (
                            "tags",
                            QueryValue::Array(vec![rfc3339("2026-06-01T00:00:00Z")]),
                        ),
                    ]),
                ),
                ("extra", rfc3339("2026-06-01T00:00:00Z")),
            ])
        };
        assert_eq!(
            request.parameters().unwrap().get("value"),
            Some(&QueryValue::Array(vec![
                normalized(1_785_242_096_000, "a@example.com"),
                normalized(-1, "b@example.com"),
            ]))
        );
        assert_eq!(request.parameter_types().unwrap().get("value"), Some(&rows));

        // The normalized request round-trips through JSON, owned and arena.
        let json = request.to_json_string().unwrap();
        assert!(
            json.contains(r#""parameter_types":{"value":{"array":{"object":{"audit":{"object":{"seen_at":"date_time","tags":{"array":"string"}}},"created_at":"date_time","email":"string","extra":"value"}}}}"#),
            "{json}"
        );
        assert_eq!(
            QueryRequest::from_json_slice(json.as_bytes()).unwrap(),
            request
        );
        let bump = arena::Bump::new();
        assert_eq!(
            ArenaQueryRequest::from_json_slice(&bump, json.as_bytes())
                .unwrap()
                .into_owned(),
            request
        );
        // Normalization is idempotent.
        let (_, values) = request.clone().into_query();
        assert_eq!(typed(rows, values["value"].clone()).unwrap(), request);
    }

    #[test]
    fn object_fields_reject_wrong_missing_extra_and_null_values_with_their_paths() {
        let rows = QueryParamType::Array(Box::new(row_type()));
        let with = |field: &str, value: QueryValue| {
            let QueryValue::Object(mut fields) = row("a@example.com", "2026-07-28T12:34:56Z")
            else {
                unreachable!("rows are objects")
            };
            fields.insert(field.to_owned(), value);
            QueryValue::Array(vec![
                row("ok@example.com", "2026-07-28T12:34:56Z"),
                QueryValue::Object(fields),
            ])
        };
        let mismatch = |value: QueryValue| match typed(rows.clone(), value) {
            Err(QueryError::ParameterTypeMismatch {
                path,
                expected,
                actual,
            }) => (path, expected, actual),
            other => panic!("expected a type mismatch, got {other:?}"),
        };
        // An unparseable datetime is an error, never a stored string.
        for invalid in ["28 July 2026", "2026-07-28", "2026-07-28T12:34:56", ""] {
            assert_eq!(
                mismatch(with("created_at", rfc3339(invalid))),
                (
                    "value[1].created_at".to_owned(),
                    QueryParamType::DateTime,
                    "string"
                ),
                "{invalid}"
            );
        }
        assert_eq!(
            mismatch(with("created_at", QueryValue::Null)),
            (
                "value[1].created_at".to_owned(),
                QueryParamType::DateTime,
                "null"
            )
        );
        assert_eq!(
            mismatch(with("created_at", QueryValue::I64(0))),
            (
                "value[1].created_at".to_owned(),
                QueryParamType::DateTime,
                "i64"
            )
        );
        assert_eq!(
            mismatch(with(
                "audit",
                object(vec![
                    ("seen_at", rfc3339("not a date")),
                    ("tags", QueryValue::Array(Vec::new())),
                ])
            )),
            (
                "value[1].audit.seen_at".to_owned(),
                QueryParamType::DateTime,
                "string"
            )
        );
        assert_eq!(
            mismatch(with("audit", rfc3339("2026-07-28T12:34:56Z"))).0,
            "value[1].audit"
        );
        assert_eq!(
            mismatch(QueryValue::Array(vec![QueryValue::Null])),
            ("value[0]".to_owned(), row_type(), "null")
        );
        // A `value` field accepts null.
        assert!(typed(rows.clone(), with("extra", QueryValue::Null)).is_ok());

        let field_mismatch = |value: QueryValue| match typed(rows.clone(), value) {
            Err(QueryError::ObjectFieldMismatch {
                path,
                missing_fields,
                extra_fields,
            }) => (path, missing_fields, extra_fields),
            other => panic!("expected a field mismatch, got {other:?}"),
        };
        let QueryValue::Object(mut missing) = row("a@example.com", "2026-07-28T12:34:56Z") else {
            unreachable!("rows are objects")
        };
        missing.remove("created_at");
        missing.remove("extra");
        assert_eq!(
            field_mismatch(QueryValue::Array(vec![QueryValue::Object(missing)])),
            (
                "value[0]".to_owned(),
                vec!["created_at".to_owned(), "extra".to_owned()],
                Vec::new()
            )
        );
        // An undeclared field, such as a misspelled datetime, is rejected
        // rather than stored untyped.
        assert_eq!(
            field_mismatch(with("createdAt", rfc3339("2026-07-28T12:34:56Z"))),
            (
                "value[1]".to_owned(),
                Vec::new(),
                vec!["createdAt".to_owned()]
            )
        );
        assert_eq!(
            field_mismatch(with(
                "audit",
                object(vec![("seen_at", rfc3339("2026-07-28T12:34:56Z"))])
            )),
            (
                "value[1].audit".to_owned(),
                vec!["tags".to_owned()],
                Vec::new()
            )
        );
        assert_eq!(
            field_mismatch(QueryValue::Array(vec![object(vec![])])),
            (
                "value[0]".to_owned(),
                vec![
                    "audit".to_owned(),
                    "created_at".to_owned(),
                    "email".to_owned(),
                    "extra".to_owned()
                ],
                Vec::new()
            )
        );
        assert!(QueryError::ObjectFieldMismatch {
            path: "rows[0]".to_owned(),
            missing_fields: vec!["a".to_owned()],
            extra_fields: vec!["b".to_owned()],
        }
        .to_string()
        .contains("rows[0]"));
    }

    #[test]
    fn object_field_declarations_parse_strictly() {
        let parse = |types: &str| {
            QueryRequest::from_json_slice(
                read_wire(
                    r#"{"value":{"a":1}}"#,
                    Some(&format!(r#"{{"value":{types}}}"#)),
                )
                .as_bytes(),
            )
        };
        assert!(parse(r#"{"object":{"a":"i64"}}"#).is_ok());
        assert!(parse(r#""object""#).is_ok());
        for (invalid, reason) in [
            (r#"{"object":{}}"#, "at least one field"),
            (r#"{"object":{"a":"i64","a":"i64"}}"#, "declared twice"),
            (r#"{"object":{"":"i64"}}"#, "field name must not be empty"),
            (
                r#"{"object":{"a":"i64","":"i64"}}"#,
                "field name must not be empty",
            ),
            (
                r#"{"array":{"object":{"":"i64"}}}"#,
                "field name must not be empty",
            ),
            (
                r#"{"object":{"a":{"nullable":{"object":{"":"date_time"}}}}}"#,
                "field name must not be empty",
            ),
            (r#"{"object":{"a":"i64"},"array":"i64"}"#, "exactly one key"),
            (r#"{"array":"i64","object":{"a":"i64"}}"#, "exactly one key"),
            (r#"{"object":"i64"}"#, "ExpectedMap"),
            (r#"{"object":{"a":"int"}}"#, "unknown variant"),
            (r#"{"record":{"a":"i64"}}"#, "unknown variant"),
            (r#"{}"#, ""),
            (r#"["object"]"#, ""),
            (r#"{"object":{"a":"i64","b":"i64"}}"#, r#"missing: [\"b\"]"#),
            (r#"{"object":{"b":"i64"}}"#, r#"undeclared: [\"a\"]"#),
        ] {
            let error = parse(invalid).expect_err(invalid).to_string();
            assert!(error.contains(reason), "{invalid}: {error}");
        }
        // Arena parsing rejects the same declarations.
        let bump = arena::Bump::new();
        let duplicate = read_wire(
            r#"{"value":{"a":1}}"#,
            Some(r#"{"value":{"object":{"a":"i64","a":"i64"}}}"#),
        );
        assert!(ArenaQueryRequest::from_json_slice(&bump, duplicate.as_bytes()).is_err());
        let empty_name = read_wire(
            r#"{"value":{"a":1}}"#,
            Some(r#"{"value":{"object":{"a":"i64","":"i64"}}}"#),
        );
        assert!(ArenaQueryRequest::from_json_slice(&bump, empty_name.as_bytes()).is_err());

        let error = ObjectFields::new([("a", QueryParamType::I64), ("a", QueryParamType::I64)]);
        assert!(matches!(error, Err(QueryError::DuplicateObjectField(name)) if name == "a"));
        assert!(matches!(
            ObjectFields::new(Vec::<(&str, QueryParamType)>::new()),
            Err(QueryError::EmptyObjectFields)
        ));
        // An empty name fails wherever it falls, even beside a duplicate.
        for fields in [
            vec![("", QueryParamType::I64)],
            vec![("a", QueryParamType::I64), ("", QueryParamType::Bool)],
            vec![("", QueryParamType::I64), ("", QueryParamType::I64)],
        ] {
            assert!(
                matches!(
                    ObjectFields::new(fields.clone()),
                    Err(QueryError::EmptyObjectFieldName)
                ),
                "{fields:?}"
            );
        }
        assert_eq!(
            QueryError::EmptyObjectFieldName.to_string(),
            "object parameter field name must not be empty"
        );
        let fields =
            ObjectFields::new([("b", QueryParamType::I64), ("a", QueryParamType::Bool)]).unwrap();
        assert_eq!(
            fields.iter().map(|(name, _)| name).collect::<Vec<_>>(),
            ["a", "b"]
        );
    }

    /// Object levels count toward the nesting bound like array levels, both
    /// in the declaration and for the values under them.
    #[test]
    fn object_field_levels_count_toward_the_nesting_bound() {
        let declared = |levels: usize, leaf: QueryParamType| {
            (0..levels).fold(leaf, |inner, _| record(vec![("k", inner)]))
        };
        let nested = |levels: usize, leaf: QueryValue| {
            (0..levels).fold(leaf, |inner, _| object(vec![("k", inner)]))
        };
        // 2 envelope levels and 253 objects.
        let at_limit = typed(
            declared(100, QueryParamType::Value),
            nested(100, nested(153, QueryValue::Null)),
        )
        .expect("a parameter at the limit is accepted");
        assert!(at_limit.check_nesting().is_ok());
        assert!(matches!(
            typed(
                declared(100, QueryParamType::Value),
                nested(100, nested(154, QueryValue::Null))
            ),
            Err(QueryError::NestingTooDeep { path, maximum })
                if maximum == MAX_REQUEST_JSON_DEPTH && path.starts_with("value.k.k")
        ));
        // A deep field in any position bounds the whole declaration: 127
        // object levels are 254 JSON levels under the envelope's 2.
        let wide = QueryParamType::Record(
            ObjectFields::new([
                ("a", QueryParamType::I64),
                ("z", declared(126, QueryParamType::I64)),
            ])
            .unwrap(),
        );
        assert!(matches!(
            typed(wide, object(vec![("a", QueryValue::I64(1))])),
            Err(QueryError::NestingTooDeep { path, .. }) if path == "value"
        ));
    }

    fn nullable(inner: QueryParamType) -> QueryParamType {
        QueryParamType::Nullable(Box::new(inner))
    }

    #[test]
    fn nullable_types_accept_null_or_normalize_to_their_inner_type() {
        // Bulk rows with an optional datetime column: every row keeps the
        // field, and a present value is still a stored datetime.
        let rows = QueryParamType::Array(Box::new(record(vec![
            ("deleted_at", nullable(QueryParamType::DateTime)),
            ("n", QueryParamType::I64),
        ])));
        let request = typed(
            rows.clone(),
            QueryValue::Array(vec![
                object(vec![
                    ("deleted_at", rfc3339("2026-07-28T14:34:56+02:00")),
                    ("n", QueryValue::I64(1)),
                ]),
                object(vec![
                    ("deleted_at", QueryValue::Null),
                    ("n", QueryValue::I64(2)),
                ]),
            ]),
        )
        .unwrap();
        let millis = crate::value::DateTime::parse_rfc3339("2026-07-28T12:34:56Z")
            .unwrap()
            .millis();
        assert_eq!(
            request.parameters().unwrap()["value"],
            QueryValue::Array(vec![
                object(vec![
                    ("deleted_at", QueryValue::DateTime(millis)),
                    ("n", QueryValue::I64(1)),
                ]),
                object(vec![
                    ("deleted_at", QueryValue::Null),
                    ("n", QueryValue::I64(2)),
                ]),
            ])
        );
        // A nullable field may be omitted, and stays absent rather than
        // becoming null; any other field must still be present, and an
        // undeclared one is still rejected.
        let omitted = QueryValue::Array(vec![
            object(vec![("n", QueryValue::I64(1))]),
            object(vec![
                ("deleted_at", rfc3339("2026-07-28T12:34:56Z")),
                ("n", QueryValue::I64(2)),
            ]),
        ]);
        assert_eq!(
            typed(rows.clone(), omitted).unwrap().parameters().unwrap()["value"],
            QueryValue::Array(vec![
                object(vec![("n", QueryValue::I64(1))]),
                object(vec![
                    ("deleted_at", QueryValue::DateTime(millis)),
                    ("n", QueryValue::I64(2)),
                ]),
            ])
        );
        assert!(matches!(
            typed(
                rows.clone(),
                QueryValue::Array(vec![object(vec![(
                    "deleted_at",
                    QueryValue::Null
                )])])
            ),
            Err(QueryError::ObjectFieldMismatch { path, missing_fields, extra_fields })
                if path == "value[0]" && missing_fields == ["n"] && extra_fields.is_empty()
        ));
        assert!(matches!(
            typed(
                rows.clone(),
                QueryValue::Array(vec![object(vec![
                    ("n", QueryValue::I64(1)),
                    ("note", QueryValue::Null),
                ])])
            ),
            Err(QueryError::ObjectFieldMismatch { missing_fields, extra_fields, .. })
                if missing_fields.is_empty() && extra_fields == ["note"]
        ));
        // Every field nullable: an empty object fits, and only an undeclared
        // field is reported even when the nullable ones are omitted.
        let optional = record(vec![
            ("a", nullable(QueryParamType::DateTime)),
            ("b", nullable(QueryParamType::I64)),
        ]);
        assert_eq!(
            typed(optional.clone(), object(vec![]))
                .unwrap()
                .parameters()
                .unwrap()["value"],
            object(vec![])
        );
        assert!(matches!(
            typed(optional.clone(), object(vec![("c", QueryValue::I64(1))])),
            Err(QueryError::ObjectFieldMismatch { missing_fields, extra_fields, .. })
                if missing_fields.is_empty() && extra_fields == ["c"]
        ));
        // A present field after an omitted one is still normalized and
        // checked against its own declaration.
        assert_eq!(
            typed(optional.clone(), object(vec![("b", QueryValue::I64(3))]))
                .unwrap()
                .parameters()
                .unwrap()["value"],
            object(vec![("b", QueryValue::I64(3))])
        );
        assert!(matches!(
            typed(optional, object(vec![("b", rfc3339("2026-07-28T12:34:56Z"))])),
            Err(QueryError::ParameterTypeMismatch { path, .. }) if path == "value.b"
        ));
        // A present value must still be the inner type.
        for (invalid, actual) in [
            (rfc3339("2026-07-28"), "string"),
            (QueryValue::I64(0), "i64"),
        ] {
            let error = typed(
                rows.clone(),
                QueryValue::Array(vec![object(vec![
                    ("deleted_at", invalid),
                    ("n", QueryValue::I64(1)),
                ])]),
            )
            .unwrap_err();
            assert!(
                matches!(
                    &error,
                    QueryError::ParameterTypeMismatch { path, expected, actual: found }
                        if path == "value[0].deleted_at"
                            && *expected == QueryParamType::DateTime
                            && *found == actual
                ),
                "{error:?}"
            );
        }
        // Top level, in arrays, and around objects.
        assert!(typed(nullable(QueryParamType::I64), QueryValue::Null).is_ok());
        assert!(typed(
            nullable(QueryParamType::I64),
            QueryValue::String("1".to_owned())
        )
        .is_err());
        assert_eq!(
            typed(
                QueryParamType::Array(Box::new(nullable(QueryParamType::F32))),
                QueryValue::Array(vec![QueryValue::Null, QueryValue::F64(1.5)]),
            )
            .unwrap()
            .parameters()
            .unwrap()["value"],
            QueryValue::Array(vec![QueryValue::Null, QueryValue::F32(1.5)])
        );
        let optional_record = nullable(record(vec![("a", QueryParamType::DateTime)]));
        assert!(typed(optional_record.clone(), QueryValue::Null).is_ok());
        assert!(matches!(
            typed(optional_record, object(vec![("a", QueryValue::Null)])),
            Err(QueryError::ParameterTypeMismatch { path, .. }) if path == "value.a"
        ));
        // The wire form round-trips, and a nullable level counts toward the
        // declared type's depth without nesting the value.
        let parse = |types: &str, values: &str| {
            QueryRequest::from_json_slice(
                read_wire(values, Some(&format!(r#"{{"value":{types}}}"#))).as_bytes(),
            )
        };
        let declared = r#"{"array":{"object":{"at":{"nullable":"date_time"}}}}"#;
        let request = parse(
            declared,
            r#"{"value":[{"at":null},{"at":"2026-07-28T12:34:56Z"}]}"#,
        )
        .unwrap();
        assert_eq!(
            serde_json::to_string(&request.parameter_types().unwrap()["value"]).unwrap(),
            declared
        );
        assert!(parse(r#"{"nullable":"i64","array":"i64"}"#, r#"{"value":1}"#).is_err());
        assert!(parse(r#"{"nullable":null}"#, r#"{"value":1}"#).is_err());
        let deep =
            |levels: usize| (0..levels).fold(QueryParamType::I64, |inner, _| nullable(inner));
        let deepest = MAX_REQUEST_JSON_DEPTH - PARAMETER_JSON_DEPTH;
        assert!(typed(deep(deepest), QueryValue::I64(1)).is_ok());
        assert!(matches!(
            typed(deep(deepest + 1), QueryValue::I64(1)),
            Err(QueryError::NestingTooDeep { .. })
        ));
    }

    /// Errors name a type by its wire spelling, so a typed object does not
    /// repeat its whole declaration in every row's error.
    #[test]
    fn type_mismatches_name_types_by_their_wire_spelling() {
        let rows = QueryParamType::Array(Box::new(row_type()));
        let error = typed(rows, QueryValue::Array(vec![rfc3339("not an object")]))
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            "parameter 'value[0]' expected object with declared fields, but received string"
        );
        for (ty, spelling) in [
            (QueryParamType::Bool, "bool"),
            (QueryParamType::I64, "i64"),
            (QueryParamType::F64, "f64"),
            (QueryParamType::F32, "f32"),
            (QueryParamType::String, "string"),
            (QueryParamType::DateTime, "date_time"),
            (QueryParamType::Bytes, "bytes"),
            (QueryParamType::Value, "value"),
            (QueryParamType::Object, "object"),
            (
                QueryParamType::Array(Box::new(nullable(QueryParamType::DateTime))),
                "array of nullable date_time",
            ),
        ] {
            assert_eq!(ty.to_string(), spelling);
        }
    }
}
