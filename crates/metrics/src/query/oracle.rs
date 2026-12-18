//! The multi-pass pipeline [`super::redact`] replaced, kept verbatim as an
//! oracle: every test here asserts the one-pass result is byte-identical to
//! it, for the canonical query and for the whole `query.execute` event.
//!
//! The old event re-parsed the canonical string, and `serde_json` parses
//! floats best-effort (no `float_roundtrip`), so an unredacted float could
//! come back one ULP off; the new event keeps it exact. A query AST has no
//! float outside a `PropertyValue` literal, so its events stay identical,
//! which the event tests check; only the canonical bytes are compared for
//! the other generated inputs.

use std::collections::{BTreeMap, HashMap};

use helix_ast::prelude::*;
use helix_ast::testing;
use proptest::prelude::*;
use serde::Serialize;
use serde_json::Value;

use super::{
    non_empty, telemetry, CanonicalQuery, ClusterId, QueryError, QueryErrorType, QueryEvent,
    QueryName, QueryOutcome, QueryType, RequestContext, TenantId, UserAgent, ValidationError,
};

// ---- The old implementation, verbatim except for the function headers. ----

/// Old `CanonicalQuery::from_telemetry_serializable` followed by the old
/// `CanonicalQuery::new` validation, returning the string it held.
fn old_telemetry_canonical<T>(value: &T) -> Result<String, ValidationError>
where
    T: Serialize,
{
    let value = serde_json::to_value(value).map_err(|_| ValidationError::InvalidRawQuery)?;
    let canonical = serde_json::to_string(&sort_json(redact_query_literals(value)))
        .map_err(|_| ValidationError::InvalidRawQuery)?;
    old_new(canonical)
}

/// Old `CanonicalQuery::new`.
fn old_new(value: impl Into<String>) -> Result<String, ValidationError> {
    let value = non_empty(value, "raw_query")?;
    serde_json::from_str::<Value>(&value).map_err(|_| ValidationError::InvalidRawQuery)?;
    Ok(value)
}

/// Old `QueryEvent::into_telemetry_with_cluster`, with the old canonical
/// query string in place of `event.raw_query`.
fn old_event(
    event: QueryEvent,
    raw_query: &str,
    cluster_id: Option<&ClusterId>,
) -> Result<telemetry::Event, telemetry::TelemetryError> {
    #[derive(Serialize)]
    struct Properties {
        #[serde(skip_serializing_if = "Option::is_none")]
        cluster_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        tenant_id: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        user_agent: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        query_name: Option<String>,
        canonical_query: Value,
        query_type: QueryType,
        latency_micros: u64,
        outcome: QueryOutcome,
        #[serde(skip_serializing_if = "Option::is_none")]
        planner_diagnostics: Option<Value>,
    }

    let mut properties = Properties {
        cluster_id: cluster_id.map(|cluster_id| cluster_id.0.clone()),
        tenant_id: event.context.tenant_id.map(|tenant_id| tenant_id.0),
        user_agent: event.context.user_agent.map(|user_agent| user_agent.0),
        query_name: event.name.map(|name| name.0),
        canonical_query: serde_json::from_str(raw_query)
            .expect("canonical query was validated at construction"),
        query_type: event.query_type,
        latency_micros: event.latency_micros,
        outcome: event.outcome,
        planner_diagnostics: event.planner_diagnostics,
    };
    let encode = |properties: &Properties| {
        telemetry::Event::with_identity(
            event.event_id.as_str(),
            "query.execute",
            event.occurred_at.as_str(),
            serde_json::to_value(properties)?,
        )
    };
    let degradations: [fn(&mut Properties); 2] = [
        |properties| properties.planner_diagnostics = None,
        |properties| properties.canonical_query = serde_json::json!({"omitted": "too_large"}),
    ];
    let mut event = encode(&properties);
    for degrade in degradations {
        if !matches!(event, Err(telemetry::TelemetryError::PropertiesTooLarge)) {
            break;
        }
        degrade(&mut properties);
        event = encode(&properties);
    }
    event
}

fn sort_json(value: Value) -> Value {
    match value {
        Value::Array(values) => Value::Array(values.into_iter().map(sort_json).collect()),
        Value::Object(values) => {
            let mut entries = values.into_iter().collect::<Vec<_>>();
            entries.sort_unstable_by(|left, right| left.0.cmp(&right.0));
            Value::Object(
                entries
                    .into_iter()
                    .map(|(key, value)| (key, sort_json(value)))
                    .collect(),
            )
        }
        scalar @ (Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_)) => scalar,
    }
}

fn redact_query_literals(value: Value) -> Value {
    match value {
        Value::Array(values) => {
            Value::Array(values.into_iter().map(redact_query_literals).collect())
        }
        Value::Object(values) => match serialized_property_value_object_kind(&values) {
            Some(kind) => serde_json::json!({"redacted_property_value": kind}),
            None => Value::Object(
                values
                    .into_iter()
                    .map(|(key, value)| (key, redact_query_literals(value)))
                    .collect(),
            ),
        },
        scalar @ (Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_)) => scalar,
    }
}

fn serialized_property_value_object_kind(
    fields: &serde_json::Map<String, Value>,
) -> Option<String> {
    if fields.len() != 1 {
        return None;
    }
    let kind = fields.keys().next().expect("single property value variant");
    matches!(
        kind.as_str(),
        "bool"
            | "i64"
            | "date_time"
            | "f64"
            | "f32"
            | "string"
            | "bytes"
            | "i64_array"
            | "f64_array"
            | "f32_array"
            | "string_array"
            | "array"
            | "object"
    )
    .then(|| kind.clone())
}

// ---- Equivalence. ----

/// Asserts the constructor matches the old one: the same canonical bytes, or
/// the same error.
fn assert_equivalent<T>(value: &T)
where
    T: Serialize + core::fmt::Debug,
{
    assert_eq!(
        old_telemetry_canonical(value).map_err(|e| e.to_string()),
        CanonicalQuery::from_telemetry_serializable(value)
            .map(|new| new.to_string())
            .map_err(|e| e.to_string()),
        "{value:?}"
    );
}

/// Unoptimized builds need several times the stack an optimized build does
/// for the deepest queries, which recurse through both pipelines, so those
/// tests run on a larger stack.
fn on_large_stack(test: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(64 << 20)
        .spawn(test)
        .expect("test thread spawns")
        .join()
        .expect("test passes");
}

/// A request and its query, as the server's capture path sees them.
fn assert_request_equivalent(name: &str, json: &[u8]) {
    let request =
        QueryRequest::from_json_slice(json).unwrap_or_else(|error| panic!("{name}: {error}"));
    assert_equivalent(request.query());
    assert_equivalent(&request);
}

/// The kind of write batch a Neo4j migration replays: nodes with embedding
/// literals, edges between them, and an update keyed by an `is_in` list.
fn migration_write_batch(nodes: usize, dimensions: usize) -> QueryRequest {
    let batch = (0..nodes).fold(write_batch(), |batch, node| {
        let embedding = (0..dimensions)
            .map(|index| (node * dimensions + index) as f32 / 7.0)
            .collect::<Vec<_>>();
        batch.var_as(
            &format!("n{node}"),
            g().add_n(
                "Document",
                vec![
                    ("neo4j_id", PropertyInput::from(format!("4:abc:{node}"))),
                    ("title", PropertyInput::from(format!("secret title {node}"))),
                    ("rank", PropertyInput::from(node as i64)),
                    ("score", PropertyInput::from(0.5_f64)),
                    ("published", PropertyInput::from(true)),
                    (
                        "created_at",
                        PropertyInput::from(PropertyValue::DateTime(1_700_000_000_000)),
                    ),
                    (
                        "tags",
                        PropertyInput::from(vec!["a".to_owned(), "b".to_owned()]),
                    ),
                    ("embedding", PropertyInput::from(embedding)),
                    ("tenant", PropertyInput::param("tenant")),
                ],
            ),
        )
    });
    let batch = (1..nodes).fold(batch, |batch, node| {
        batch.var_as(
            &format!("e{node}"),
            g().n(NodeRef::var(format!("n{}", node - 1))).add_e(
                "CITES",
                NodeRef::var(format!("n{node}")),
                vec![("weight", PropertyInput::from(0.25_f32))],
            ),
        )
    });
    QueryRequest::write(
        batch
            .var_as(
                "updated",
                g().n_with_label_where(
                    "Document",
                    Predicate::is_in("neo4j_id", vec!["4:abc:0".to_owned(), "4:abc:1".to_owned()]),
                )
                .set_property("embedding", vec![0.5_f32; dimensions]),
            )
            .returning(["n0"]),
    )
}

#[test]
fn ast_samples_match_the_old_pipeline() {
    testing::property_values()
        .iter()
        .for_each(assert_equivalent);
    testing::property_values()
        .into_iter()
        .map(PropertyInput::Value)
        .for_each(|input| assert_equivalent(&input));
    testing::exprs().iter().for_each(assert_equivalent);
    testing::predicates().iter().for_each(assert_equivalent);
    testing::ast_nodes().iter().for_each(assert_equivalent);
    testing::index_specs().iter().for_each(assert_equivalent);
}

/// A hybrid step's query vector, query text and tenant literals are
/// redacted; its structure, `rrf_k`, arm counts and limit stay readable, as a
/// search's `k` does.
#[test]
fn hybrid_search_redacts_arm_queries_but_keeps_counts() {
    let step = g()
        .hybrid_search_nodes(
            "Doc",
            HybridVectorArm::new("embedding", vec![0.125, -0.5], 50),
            HybridTextArm::new("body", "secret words", 40),
            10,
            RrfK::new(7).unwrap(),
            Some(PropertyInput::from("tenant-secret")),
        )
        .into_ast();
    assert_equivalent(&step);
    assert_eq!(
        CanonicalQuery::from_telemetry_serializable(&step)
            .unwrap()
            .to_string(),
        r#"{"hybrid_search_nodes":{"label":"Doc","limit":{"literal":10},"rrf_k":7,"tenant_value":{"value":{"redacted_property_value":"string"}},"text":{"k":{"literal":40},"property":"body","query_text":{"value":{"redacted_property_value":"string"}}},"vector":{"k":{"literal":50},"property":"embedding","query_vector":{"value":{"redacted_property_value":"f32_array"}}}}}"#
    );
}

#[test]
fn requests_match_the_old_pipeline() {
    on_large_stack(|| {
        testing::every_variant()
            .into_iter()
            .chain(testing::fixtures())
            .chain([
                testing::deep_chain(testing::MAX_DEEP_CHAIN_STEPS),
                testing::wide_batch(32),
                testing::predicate_heavy(32),
                testing::string_heavy_projection(8, 16),
                testing::bulk_write_untyped(4, 8),
                testing::bulk_write_typed(4, 8),
                testing::count_with_unused_params(512),
            ])
            .for_each(|shape| assert_request_equivalent(&shape.name, &shape.json));
    });
    let migration = migration_write_batch(8, 16);
    assert_equivalent(migration.query());
    assert_equivalent(&migration);
    let read = QueryRequest::read(
        read_batch()
            .var_as(
                "users",
                g().n_with_label_where(
                    "User",
                    Predicate::is_in("email", vec!["a@example.com".to_owned()]),
                )
                .limit(10_usize)
                .value_map(Some(vec!["$id", "email"])),
            )
            .var_as(
                "near",
                g().vector_search_nodes(
                    "Doc",
                    "embedding",
                    vec![0.1, 0.2, 0.3],
                    5,
                    Some(PropertyValue::from("tenant-1")),
                ),
            )
            .returning(["users", "near"]),
    );
    assert_equivalent(read.query());
}

/// The old pipeline re-parsed its output, so `serde_json`'s 128-container
/// limit decided which queries produced telemetry; measured after redaction.
#[test]
fn nesting_limit_matches_the_old_pipeline() {
    use super::tests::nested;

    on_large_stack(|| {
        for levels in [126, 127, 128, 129, 255] {
            assert_equivalent(&nested(levels, Value::from(1)));
            assert_equivalent(&nested(levels - 1, serde_json::json!({})));
            assert_equivalent(&nested(
                levels - 1,
                serde_json::json!({"string": nested(200, Value::Null)}),
            ));
        }
        (56..=66)
            .chain([16, testing::MAX_DEEP_CHAIN_STEPS])
            .map(testing::deep_chain)
            .for_each(|shape| assert_request_equivalent(&shape.name, &shape.json));
    });
}

#[test]
fn parameter_types_match_the_old_pipeline() {
    let record = || {
        QueryParamType::Record(
            ObjectFields::new([
                ("string", QueryParamType::String),
                (
                    "at",
                    QueryParamType::Nullable(Box::new(QueryParamType::DateTime)),
                ),
            ])
            .expect("fields"),
        )
    };
    let single = QueryParamType::Record(
        ObjectFields::new([("f32_array", QueryParamType::F32)]).expect("fields"),
    );
    let types = [
        QueryParamType::Bool,
        QueryParamType::I64,
        QueryParamType::F64,
        QueryParamType::F32,
        QueryParamType::String,
        QueryParamType::DateTime,
        QueryParamType::Bytes,
        QueryParamType::Value,
        QueryParamType::Object,
        record(),
        single,
        QueryParamType::Array(Box::new(QueryParamType::Object)),
        QueryParamType::Array(Box::new(record())),
        QueryParamType::Nullable(Box::new(QueryParamType::I64)),
        QueryParamType::Nullable(Box::new(record())),
        QueryParamType::Nullable(Box::new(QueryParamType::Array(Box::new(
            QueryParamType::F32,
        )))),
    ];
    types.iter().for_each(assert_equivalent);
    assert_equivalent(&types);
    assert_equivalent(&BTreeMap::from([("rows", types[12].clone())]));
}

/// Shapes the AST does not produce today but serde can: every serializer
/// entry point, single-key maps however they are built, and map keys.
#[test]
fn serde_shapes_match_the_old_pipeline() {
    #[derive(Debug, Serialize)]
    #[serde(rename_all = "snake_case")]
    enum Shapes {
        Unit,
        Bool,
        String(String),
        F32Array(f32, f32),
        Object { a: u8, b: Vec<u8> },
        Pair(u8, Option<u8>),
        Point { string: u8 },
        Wide { x: u8, y: u8 },
        Nested(Box<Shapes>),
        Wrapped(Newtype),
        Empty(UnitStruct),
        Tuple((u8, &'static str)),
    }
    #[derive(Debug, Serialize)]
    struct Newtype(Vec<Shapes>);
    #[derive(Debug, Serialize)]
    struct UnitStruct;
    #[derive(Debug, Serialize)]
    struct TupleStruct(u8, Shapes);
    #[derive(Debug, Serialize)]
    struct Sparse {
        #[serde(skip_serializing_if = "Option::is_none")]
        string: Option<u8>,
        #[serde(skip_serializing_if = "Option::is_none")]
        other: Option<u8>,
    }
    #[derive(Debug, Serialize)]
    #[serde(tag = "string")]
    enum Internal {
        A,
        B { x: u8 },
    }
    #[derive(Debug, Serialize)]
    #[serde(tag = "t", content = "c")]
    enum Adjacent {
        I64(i64),
    }
    #[derive(Debug, Serialize)]
    #[serde(untagged)]
    enum Untagged {
        Map(BTreeMap<String, u8>),
        Number(f64),
    }
    #[derive(Debug, Serialize)]
    struct Flattened {
        #[serde(flatten)]
        inner: BTreeMap<String, u8>,
    }
    #[derive(Debug, Serialize, PartialEq, Eq, PartialOrd, Ord)]
    #[serde(rename_all = "snake_case")]
    enum Key {
        F64,
        Other,
    }
    /// Entries in the order given, so keys can repeat or be floats.
    #[derive(Debug)]
    struct Entries<K, V>(Vec<(K, V)>);
    impl<K: Serialize, V: Serialize> Serialize for Entries<K, V> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.collect_map(self.0.iter().map(|(key, value)| (key, value)))
        }
    }
    #[derive(Debug)]
    struct Bytes(&'static [u8]);
    impl Serialize for Bytes {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.serialize_bytes(self.0)
        }
    }

    [
        Shapes::Unit,
        Shapes::Bool,
        Shapes::String("secret".to_owned()),
        Shapes::F32Array(0.1, f32::NAN),
        Shapes::Object { a: 1, b: vec![2] },
        Shapes::Pair(1, None),
        Shapes::Point { string: 1 },
        Shapes::Wide { x: 1, y: 2 },
        Shapes::Nested(Box::new(Shapes::String("x".to_owned()))),
        Shapes::Wrapped(Newtype(vec![Shapes::Unit, Shapes::Point { string: 2 }])),
        Shapes::Empty(UnitStruct),
        Shapes::Tuple((1, "string")),
    ]
    .iter()
    .for_each(assert_equivalent);
    assert_equivalent(&TupleStruct(7, Shapes::Bool));
    assert_equivalent(&Sparse {
        string: Some(1),
        other: None,
    });
    assert_equivalent(&Sparse {
        string: Some(1),
        other: Some(2),
    });
    assert_equivalent(&Sparse {
        string: None,
        other: None,
    });
    assert_equivalent(&[Internal::A, Internal::B { x: 1 }]);
    assert_equivalent(&Adjacent::I64(5));
    assert_equivalent(&[
        Untagged::Map(BTreeMap::from([("bytes".to_owned(), 1)])),
        Untagged::Map(BTreeMap::new()),
        Untagged::Number(f64::INFINITY),
    ]);
    assert_equivalent(&Flattened {
        inner: BTreeMap::from([("i64".to_owned(), 1)]),
    });
    assert_equivalent(&Flattened {
        inner: BTreeMap::new(),
    });
    assert_equivalent(&(i128::MIN, u128::MAX));
    assert_equivalent(&(
        i128::from(i64::MIN),
        u128::from(u64::MAX),
        -0.0_f64,
        f32::MIN_POSITIVE,
    ));
    assert_equivalent(&('é', "tab\t\"quote\"", (), Some(()), None::<u8>));
    assert_equivalent(&Bytes(&[0, 255]));
    assert_equivalent(&BTreeMap::from([(Bytes(&[1]).0, 1)]));
    assert_equivalent(&BTreeMap::from([(-3_i64, 1_u8), (4, 2)]));
    assert_equivalent(&BTreeMap::from([(u128::MAX, 1_u8)]));
    assert_equivalent(&BTreeMap::from([(true, "string")]));
    assert_equivalent(&BTreeMap::from([('x', 1_u8)]));
    assert_equivalent(&BTreeMap::from([(Key::F64, 1_u8)]));
    assert_equivalent(&BTreeMap::from([(Key::F64, 1_u8), (Key::Other, 2)]));
    assert_equivalent(&BTreeMap::from([(Some(1_u8), 1_u8)]));
    assert_equivalent(&BTreeMap::from([((), 1_u8)]));
    assert_equivalent(&BTreeMap::from([((1_u8, 2_u8), 1_u8)]));
    assert_equivalent(&Entries(vec![(0.1_f32, 1_u8), (2.5, 2)]));
    assert_equivalent(&Entries(vec![(f64::NAN, 1_u8)]));
    assert_equivalent(&Entries(vec![("string", 1_u8), ("string", 2)]));
    assert_equivalent(&Entries(vec![("a", 1_u8), ("a", 2), ("object", 3)]));
    assert_equivalent(&HashMap::from([("z", 1_u8), ("a", 2), ("m", 3)]));
    for json in [
        serde_json::json!({}),
        serde_json::json!([]),
        serde_json::json!(null),
        serde_json::json!({"object": {}}),
        serde_json::json!({"string": null}),
        serde_json::json!({"string": 1, "x": 2}),
        serde_json::json!({"redacted_property_value": "string"}),
        serde_json::json!({"null": {"string": "x"}}),
        serde_json::json!([{"f32_array": [1.0]}, {"array": [{"string": "x"}]}]),
        serde_json::json!({"array": [{"object": {"string": "x"}}]}),
        serde_json::json!({"x": {"y": {"z": {"bool": true}}}}),
    ] {
        assert_equivalent(&json);
    }
}

// ---- Events. ----

fn event(
    name: Option<&str>,
    raw_query: CanonicalQuery,
    planner_diagnostics: Option<Value>,
) -> QueryEvent {
    QueryEvent {
        event_id: "018f6f1e-0000-7000-8000-000000000001".to_owned(),
        occurred_at: "2026-07-28T12:00:00Z".to_owned(),
        name: name.map(|name| QueryName::new(name).expect("query name")),
        raw_query,
        query_type: QueryType::Write,
        latency_micros: u64::MAX,
        context: RequestContext {
            tenant_id: Some(TenantId::new("tenant-1").expect("tenant ID")),
            user_agent: UserAgent::from_header("helix-foundry/0.1.3 (linux)"),
        },
        outcome: QueryOutcome::Failed {
            errors: vec![QueryError {
                error_type: QueryErrorType::Conflict,
                message: "write conflict".to_owned(),
            }],
        },
        planner_diagnostics,
    }
}

/// Asserts the new conversion sends exactly the old event, or fails alike.
fn assert_event_equivalent<T: Serialize + core::fmt::Debug>(
    query: &T,
    name: Option<&str>,
    planner_diagnostics: Option<Value>,
) {
    let old_raw = old_telemetry_canonical(query).expect("old canonical query");
    let raw = CanonicalQuery::from_telemetry_serializable(query).expect("canonical query");
    let cluster = ClusterId::new("cluster-1").expect("cluster ID");
    for cluster_id in [None, Some(&cluster)] {
        let encode = |event: Result<telemetry::Event, telemetry::TelemetryError>| {
            event
                .map(|event| serde_json::to_string(&event).expect("encode event"))
                .map_err(|error| error.to_string())
        };
        let old = encode(old_event(
            event(name, raw.clone(), planner_diagnostics.clone()),
            &old_raw,
            cluster_id,
        ));
        let new = encode(
            event(name, raw.clone(), planner_diagnostics.clone())
                .into_telemetry_with_cluster(cluster_id),
        );
        assert_eq!(old, new, "{query:?}");
    }
}

#[test]
fn events_match_the_old_conversion() {
    let diagnostics = serde_json::json!({"statistics": {"total_operators": 1}, "insights": []});
    let huge =
        |fill: &str| serde_json::json!({"insights": fill.repeat(telemetry::MAX_PROPERTIES_BYTES)});
    let migration = migration_write_batch(64, 32);
    let small = serde_json::json!({"queries": [], "returns": ["users"]});

    assert_event_equivalent(
        migration.query(),
        Some("migrate"),
        Some(diagnostics.clone()),
    );
    assert_event_equivalent(&small, None, None);
    assert_event_equivalent(&small, Some("q"), Some(diagnostics));
    // Diagnostics dropped.
    assert_event_equivalent(&small, Some("q"), Some(huge("d")));
    // Diagnostics dropped, then the query omitted.
    assert_event_equivalent(
        &serde_json::json!({"q": "q".repeat(telemetry::MAX_PROPERTIES_BYTES)}),
        Some("q"),
        Some(huge("d")),
    );
    assert_event_equivalent(&migration_write_batch(1024, 1), Some("q"), None);
    // Still too large after both degradations.
    assert_event_equivalent(
        &small,
        Some("n".repeat(telemetry::MAX_PROPERTIES_BYTES).as_str()),
        None,
    );
}

// ---- Generated inputs. ----

/// Keys that make single-key objects ambiguous: every redacted kind, near
/// misses, and the redaction's own key.
static KEYS: [&str; 19] = [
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
    "null",
    "value",
    "constant",
    "redacted_property_value",
    "String",
    "",
];

fn key() -> impl Strategy<Value = String> {
    prop_oneof![
        prop::sample::select(&KEYS[..]).prop_map(str::to_owned),
        "[a-z_]{0,6}",
    ]
}

fn json() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        any::<u64>().prop_map(Value::from),
        any::<f64>().prop_map(Value::from),
        any::<f32>().prop_map(Value::from),
        prop::sample::select(&KEYS[..]).prop_map(Value::from),
        ".{0,8}".prop_map(Value::from),
    ];
    leaf.prop_recursive(6, 64, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
            prop::collection::btree_map(key(), inner, 0..4)
                .prop_map(|map| Value::Object(map.into_iter().collect())),
        ]
    })
}

fn property_value() -> impl Strategy<Value = PropertyValue> {
    let leaf = prop_oneof![
        Just(PropertyValue::Null),
        any::<bool>().prop_map(PropertyValue::Bool),
        any::<i64>().prop_map(PropertyValue::I64),
        any::<i64>().prop_map(PropertyValue::DateTime),
        any::<f64>().prop_map(PropertyValue::F64),
        any::<f32>().prop_map(PropertyValue::F32),
        ".{0,8}".prop_map(PropertyValue::String),
        prop::collection::vec(any::<u8>(), 0..8).prop_map(PropertyValue::Bytes),
        prop::collection::vec(any::<i64>(), 0..8).prop_map(PropertyValue::I64Array),
        prop::collection::vec(any::<f64>(), 0..8).prop_map(PropertyValue::F64Array),
        prop::collection::vec(any::<f32>(), 0..64).prop_map(PropertyValue::F32Array),
        prop::collection::vec(".{0,4}", 0..4).prop_map(PropertyValue::StringArray),
    ];
    leaf.prop_recursive(5, 48, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(PropertyValue::Array),
            prop::collection::btree_map(key(), inner, 0..4).prop_map(PropertyValue::Object),
        ]
    })
}

fn query_value() -> impl Strategy<Value = QueryValue> {
    let leaf = prop_oneof![
        Just(QueryValue::Null),
        any::<bool>().prop_map(QueryValue::Bool),
        any::<i64>().prop_map(QueryValue::I64),
        any::<f64>().prop_map(QueryValue::F64),
        any::<f32>().prop_map(QueryValue::F32),
        (-62_135_596_800_000_i64..253_402_300_800_000).prop_map(QueryValue::DateTime),
        prop::sample::select(&KEYS[..]).prop_map(|key| QueryValue::String(key.to_owned())),
    ];
    leaf.prop_recursive(5, 48, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(QueryValue::Array),
            prop::collection::btree_map(key(), inner, 0..4).prop_map(QueryValue::Object),
        ]
    })
}

fn param_type() -> impl Strategy<Value = QueryParamType> {
    let leaf = prop_oneof![
        Just(QueryParamType::Bool),
        Just(QueryParamType::I64),
        Just(QueryParamType::F64),
        Just(QueryParamType::F32),
        Just(QueryParamType::String),
        Just(QueryParamType::DateTime),
        Just(QueryParamType::Bytes),
        Just(QueryParamType::Value),
        Just(QueryParamType::Object),
    ];
    leaf.prop_recursive(4, 24, 3, |inner| {
        prop_oneof![
            inner
                .clone()
                .prop_map(|inner| QueryParamType::Array(Box::new(inner))),
            inner
                .clone()
                .prop_map(|inner| QueryParamType::Nullable(Box::new(inner))),
            // Declared field names must be non-empty; object values keep
            // generating empty keys through `key()` alone.
            prop::collection::btree_map(
                key().prop_filter("non-empty field name", |name| !name.is_empty()),
                inner,
                1..3,
            )
            .prop_map(|fields| {
                QueryParamType::Record(
                    ObjectFields::new(fields).expect("distinct non-empty fields"),
                )
            }),
        ]
    })
}

proptest! {
    #[test]
    fn generated_json_matches_the_old_pipeline(value in json()) {
        assert_equivalent(&value);
    }

    #[test]
    fn generated_property_values_match_the_old_pipeline(value in property_value(), name in key()) {
        assert_equivalent(&value);
        assert_equivalent(&BTreeMap::from([(name.clone(), value.clone())]));
        let query = QueryRequest::write(write_batch().var_as(
            "n",
            g().add_n("Doc", vec![(name.clone(), PropertyInput::Value(value.clone()))])
                .set_property(name.clone(), value.clone()),
        ));
        assert_equivalent(query.query());
        assert_event_equivalent(query.query(), Some("q"), None);
        let read = QueryRequest::read(read_batch().var_as(
            "n",
            g().n_where(Predicate::eq(name, value)),
        ));
        assert_equivalent(read.query());
    }

    #[test]
    fn generated_query_values_and_types_match_the_old_pipeline(
        value in query_value(),
        ty in param_type(),
    ) {
        assert_equivalent(&value);
        assert_equivalent(&ty);
        assert_equivalent(&(value, ty));
    }
}
