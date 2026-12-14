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
    /// Until then those entities are served as last published, so a search,
    /// whole-index or prefiltered, may return a node or edge that has since
    /// moved to another tenant partition, changed label, or lost the indexed
    /// property. [`Self::Strong`] never returns such a row.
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
mod tests;
