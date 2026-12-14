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
    let objects =
        |levels: usize| (0..levels).fold(QueryValue::I64(1), |inner, _| object(vec![("k", inner)]));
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
            &build(&at_limit).unwrap_or_else(|error| panic!("{case} at the limit builds: {error}")),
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
        let types = ty.map(|ty| format!(r#"{{"value":{}}}"#, serde_json::to_string(&ty).unwrap()));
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
    assert!(
        QueryRequest::from_json_slice(format!("{{\"x\":{}", "[".repeat(100_000)).as_bytes())
            .unwrap_err()
            .to_string()
            .contains("nesting")
    );
    let depth = |levels: usize| {
        format!(
            "{{\"x\":{}{}}}",
            "[".repeat(levels - 1),
            "]".repeat(levels - 1)
        )
    };
    assert!(check_json_depth::<simd_json::Error>(depth(MAX_REQUEST_JSON_DEPTH).as_bytes()).is_ok());
    assert!(
        check_json_depth::<simd_json::Error>(depth(MAX_REQUEST_JSON_DEPTH + 1).as_bytes()).is_err()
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

            let innermost =
                (0..DEPTH).try_fold(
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
        (include_str!("../../../../docs/openapi.json")).as_bytes(),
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
        untyped.try_insert_typed_parameter("typed", QueryParamType::Bool, QueryValue::Bool(true),),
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
    let typed =
        simd_json::from_reader::<_, QueryRequest>(raw.as_bytes()).expect("valid typed f32 request");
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
        let QueryValue::Object(mut fields) = row("a@example.com", "2026-07-28T12:34:56Z") else {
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
    let deep = |levels: usize| (0..levels).fold(QueryParamType::I64, |inner, _| nullable(inner));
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
