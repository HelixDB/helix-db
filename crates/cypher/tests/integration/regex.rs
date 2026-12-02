//! openCypher's regular-expression match, `value =~ pattern`.
use helix_planner::{catalog, context, exec, ir, relational as r};
use std::collections::BTreeMap;

struct NoGraph;
impl r::GraphValues for NoGraph {
    fn properties(&self, _: r::Entity) -> r::Result<&r::GraphProperties> {
        panic!("scalar test performed graph access")
    }
    fn label(&self, _: r::Entity) -> r::Result<Option<&str>> {
        panic!("scalar test performed graph access")
    }
}

/// Compile `text`, a single `RETURN`, and evaluate its first item.
fn evaluate(text: &str, parameters: &[(&str, r::Value)]) -> r::Result<r::Value> {
    let query = helix_cypher::compile(text)?;
    let r::Operator::Project { items, .. } = &query.operators()[0] else {
        panic!("expected projection: {text}")
    };
    let parameters = parameters
        .iter()
        .map(|(name, value)| ((*name).to_owned(), value.clone()))
        .collect::<BTreeMap<_, _>>();
    r::Evaluation {
        row: &[],
        parameters: &parameters,
        graph: &NoGraph,
        group: None,
        max_collection_items: 1000,
        memory: r::EvaluationMemory::new(usize::MAX),
        statement_time: 0,
        regexes: &r::RegexCache::default(),
    }
    .eval(&items[0].expression)
}

fn text(value: &str) -> r::Value {
    r::Value::String(value.into())
}

#[test]
fn a_pattern_must_match_the_whole_string() {
    use r::Value as V;
    // Rust source strings: the Cypher text needs `\\` for one backslash.
    for (query, expected) in [
        ("RETURN 'abc' =~ 'a.c'", V::Boolean(true)),
        ("RETURN 'abcd' =~ 'a.c'", V::Boolean(false)),
        ("RETURN 'xabc' =~ 'abc'", V::Boolean(false)),
        ("RETURN 'abc' =~ '.*b.*'", V::Boolean(true)),
        // An alternation is anchored as a whole, not branch by branch.
        ("RETURN 'ab' =~ 'a|ab'", V::Boolean(true)),
        ("RETURN 'xb' =~ 'a|b'", V::Boolean(false)),
        ("RETURN 'NCT01234567' =~ 'NCT\\\\d{8}'", V::Boolean(true)),
        ("RETURN 'NCT0123456' =~ 'NCT\\\\d{8}'", V::Boolean(false)),
        ("RETURN '(a)' =~ '\\\\(a\\\\)'", V::Boolean(true)),
        // `.` is one code point and does not match a newline unless `(?s)`.
        ("RETURN 'é😀' =~ '..'", V::Boolean(true)),
        ("RETURN 'e\\u0301' =~ '.'", V::Boolean(false)),
        ("RETURN 'a\\nb' =~ 'a.b'", V::Boolean(false)),
        ("RETURN 'a\\nb' =~ '(?s)a.b'", V::Boolean(true)),
        // The pattern ends at the end of the value, not at a line end.
        ("RETURN 'a\\nb' =~ '(?m)a$'", V::Boolean(false)),
        // Case folding is opt-in and Unicode simple folding.
        ("RETURN 'ABC' =~ 'abc'", V::Boolean(false)),
        ("RETURN 'ABC' =~ '(?i)abc'", V::Boolean(true)),
        ("RETURN 'k' =~ '(?i)\\u212A'", V::Boolean(true)),
        ("RETURN 'Straße' =~ '(?i)STRASSE'", V::Boolean(false)),
        // Patterns that match the empty string are allowed.
        ("RETURN '' =~ ''", V::Boolean(true)),
        ("RETURN 'a' =~ ''", V::Boolean(false)),
        ("RETURN '' =~ 'a*'", V::Boolean(true)),
        ("RETURN 'x' =~ '[^\\\\s\\\\S]'", V::Boolean(false)),
    ] {
        assert_eq!(
            evaluate(query, &[]).unwrap_or_else(|e| panic!("{query}: {e}")),
            expected,
            "{query}"
        );
    }
}

#[test]
fn null_and_non_string_operands_are_null() {
    use r::Value as V;
    for query in [
        "RETURN null =~ 'a'",
        "RETURN 'a' =~ null",
        "RETURN null =~ null",
        "RETURN 1 =~ '1'",
        "RETURN 'a' =~ 1",
        "RETURN true =~ 'true'",
        "RETURN [1] =~ '.*'",
        "RETURN {a: 'a'} =~ '.*'",
        // The first match is a Boolean, which is not a string.
        "RETURN 'a' =~ 'a' =~ 'true'",
    ] {
        assert_eq!(evaluate(query, &[]).unwrap(), V::Null, "{query}");
    }
    assert_eq!(evaluate("RETURN NOT (null =~ 'a')", &[]).unwrap(), V::Null);
}

#[test]
fn regex_match_binds_like_the_other_string_predicates() {
    use r::Value as V;
    for (query, expected) in [
        // Tighter than comparison: `('ab' =~ 'a.') = true`.
        ("RETURN 'ab' =~ 'a.' = true", V::Boolean(true)),
        ("RETURN true = 'ab' =~ 'a.'", V::Boolean(true)),
        // Looser than arithmetic: `('a' + 'b') =~ 'ab'`.
        ("RETURN 'a' + 'b' =~ 'ab'", V::Boolean(true)),
        ("RETURN 'ab' =~ 'a' + 'b'", V::Boolean(true)),
        ("RETURN NOT 'a' =~ 'b'", V::Boolean(true)),
        ("RETURN 'a' =~ 'a' AND 'b' =~ 'c'", V::Boolean(false)),
        ("RETURN 'a' =~ 'b' OR 'b' =~ 'b'", V::Boolean(true)),
        ("RETURN 'a' =~ 'a' IS NULL", V::Boolean(false)),
        ("RETURN 'a'=~'a'", V::Boolean(true)),
    ] {
        assert_eq!(evaluate(query, &[]).unwrap(), expected, "{query}");
    }
    let query = helix_cypher::compile("RETURN 'a' =~ 'a' AS matched").unwrap();
    let (name, slot) = &query.returns()[0];
    assert_eq!(name, "matched");
    assert_eq!(
        query.bindings()[slot.0 as usize].value_type,
        r::ValueType::Boolean
    );
    let r::Operator::Project { items, .. } = &query.operators()[0] else {
        panic!("expected projection")
    };
    assert!(matches!(
        items[0].expression,
        r::Expression::Binary(r::Binary::RegexMatch, ..)
    ));
}

#[test]
fn the_operator_is_one_token() {
    assert_eq!(
        helix_cypher::redact_literals("MATCH (n) WHERE n.name=~'A.*' RETURN n").unwrap(),
        "MATCH ( n ) WHERE n . name =~ ? RETURN n"
    );
    // `~` alone is not Cypher, so `= ~` is not the operator.
    let error = helix_cypher::compile("RETURN 'a' = ~ 'a'").unwrap_err();
    assert_eq!(
        (error.category.as_str(), error.detail.as_str()),
        ("syntax_error", "unexpected_syntax")
    );
    // A regex escape needs a doubled backslash, as in every Cypher string.
    let error = helix_cypher::compile("RETURN 'a1' =~ 'a\\d'").unwrap_err();
    assert_eq!(error.category, "syntax_error");
}

#[test]
fn parameters_supply_values_and_patterns() {
    use r::Value as V;
    let query = "RETURN $value =~ $pattern";
    for (value, pattern, expected) in [
        (text("BRCA1"), text("(?i)brca[12]"), V::Boolean(true)),
        (text("BRCA3"), text("(?i)brca[12]"), V::Boolean(false)),
        (V::Null, text("a"), V::Null),
        (text("a"), V::Null, V::Null),
        (V::Integer(7), text("7"), V::Null),
        (text("7"), V::Integer(7), V::Null),
    ] {
        assert_eq!(
            evaluate(
                query,
                &[("value", value.clone()), ("pattern", pattern.clone())]
            )
            .unwrap(),
            expected,
            "{value:?} =~ {pattern:?}"
        );
    }
}

#[test]
fn invalid_literal_patterns_fail_at_compile_time() {
    let too_long = format!("RETURN 'a' =~ '{}'", "a".repeat(4097));
    for query in [
        "RETURN 'a' =~ '('",
        "RETURN 'a' =~ '[z-a]'",
        "RETURN 'a' =~ 'a)|(b'",
        "RETURN 'a' =~ '(?<n>a)\\\\k<n>'",
        "MATCH (n) WHERE n.name =~ 'a{2,1}' RETURN n",
        "MATCH (n) RETURN CASE WHEN false THEN n.name =~ '(' END",
        too_long.as_str(),
    ] {
        let error = helix_cypher::compile(query).unwrap_err();
        assert_eq!(
            error.code(),
            "syntax_error:compile:invalid_regex",
            "{query}: {error}"
        );
        assert!(
            error.message.starts_with("invalid regular expression: "),
            "{error}"
        );
        assert_eq!(helix_cypher::api::ErrorClass::of(&error).http_status(), 400);
    }
    // The span is the pattern's.
    let query = "RETURN 'a' =~ '(' AS x";
    let span = helix_cypher::compile(query).unwrap_err().span.unwrap();
    assert_eq!(&query[span.start..span.end], "'('");
    // Errors in the operands come first, in written order.
    assert_eq!(
        helix_cypher::compile("RETURN x =~ '('").unwrap_err().detail,
        "undefined_variable"
    );
}

/// A string parameter that is not a valid pattern, or a variable projected
/// from one or from a literal, fails the parameter check that runs before
/// execution, with the literal's error, wherever the `=~` sits and however
/// the value reaches it. Non-string values keep `=~`'s null result, and
/// computed patterns are left to run.
#[test]
fn invalid_bound_patterns_fail_the_parameter_check() {
    let check = |query: &str, parameters: &[(&str, r::Value)]| {
        let parameters = parameters
            .iter()
            .map(|(name, value)| ((*name).to_owned(), value.clone()))
            .collect::<BTreeMap<_, _>>();
        helix_cypher::compile(query)
            .unwrap_or_else(|error| panic!("{query}: {error}"))
            .check_parameter_comparisons(&parameters)
    };
    let map = |value: r::Value| r::Value::Map([("p".to_owned(), value)].into());
    for (query, parameters) in [
        ("RETURN 'a' =~ $p", vec![("p", text("("))]),
        ("RETURN null =~ $p", vec![("p", text("[z-a]"))]),
        (
            "MATCH (n) WHERE n.name =~ $p RETURN n",
            vec![("p", text("("))],
        ),
        (
            "MATCH (n) WHERE NOT (n.name =~ $p OR n.x = 1) RETURN count(n)",
            vec![("p", text("("))],
        ),
        (
            "MATCH (n) RETURN CASE WHEN false THEN n.name =~ $p END",
            vec![("p", text("("))],
        ),
        (
            "MATCH (n) WHERE n.name =~ $p RETURN n LIMIT 0",
            vec![("p", text("("))],
        ),
        ("RETURN 'a' =~ $m.p", vec![("m", map(text("(")))]),
        (
            "WITH $p AS p MATCH (n) WHERE n.name =~ p RETURN n",
            vec![("p", text("a{2,1}"))],
        ),
        ("UNWIND [1] AS x RETURN 'a' =~ $p", vec![("p", text("("))]),
        // A variable projected from a literal is as fixed as the literal.
        ("WITH '(' AS p MATCH (n) WHERE n.name =~ p RETURN n", vec![]),
        ("WITH '(' AS p WITH p AS q RETURN 'a' =~ q", vec![]),
    ] {
        let error = check(query, &parameters)
            .err()
            .unwrap_or_else(|| panic!("{query} must fail"));
        assert_eq!(
            error.code(),
            "syntax_error:compile:invalid_regex",
            "{query}: {error}"
        );
        assert!(
            error.message.starts_with("invalid regular expression: "),
            "{error}"
        );
        assert_eq!(helix_cypher::api::ErrorClass::of(&error).http_status(), 400);
    }
    for (query, parameters) in [
        ("RETURN 'a' =~ $p", vec![("p", text("a"))]),
        ("RETURN 'a' =~ $p", vec![("p", r::Value::Integer(1))]),
        ("RETURN 'a' =~ $p", vec![("p", r::Value::Null)]),
        ("RETURN 'a' =~ $m.p", vec![("m", map(r::Value::Null))]),
        // `$p` is only the value; the pattern is the literal.
        ("RETURN $p =~ 'a'", vec![("p", text("("))]),
        // A computed pattern is known only when a row evaluates it, and a
        // map built in the query is computed.
        ("RETURN 'a' =~ ($p + '')", vec![("p", text("("))]),
        ("WITH {p: '('} AS m RETURN 'a' =~ m.p", vec![]),
        // An UNWIND variable is a row value, not the parameter.
        (
            "WITH $p AS p UNWIND ['a'] AS p2 RETURN 'a' =~ p2",
            vec![("p", text("("))],
        ),
        ("WITH 'a' AS p RETURN 'a' =~ p", vec![]),
        ("WITH '(' AS p WITH 'a' AS p RETURN 'a' =~ p", vec![]),
        ("WITH '(' AS p UNWIND [p] AS q RETURN 'a' =~ q", vec![]),
        // A literal variable still leaves comparisons to the binder.
        ("WITH 'a' AS p RETURN p = 'b'", vec![]),
    ] {
        check(query, &parameters).unwrap_or_else(|error| panic!("{query}: {error}"));
    }
}

#[test]
fn invalid_runtime_patterns_are_argument_errors() {
    for (query, parameters) in [
        ("RETURN 'a' =~ $p", vec![("p", text("("))]),
        // The pattern is checked even when the value is not a string.
        ("RETURN null =~ $p", vec![("p", text("("))]),
        ("RETURN 1 =~ $p", vec![("p", text("[z-a]"))]),
        ("RETURN 'a' =~ ('(' + '')", Vec::new()),
    ] {
        let error = evaluate(query, &parameters).unwrap_err();
        assert_eq!(
            error.code(),
            "argument_error:runtime:invalid_regex",
            "{query}: {error}"
        );
        assert_eq!(helix_cypher::api::ErrorClass::of(&error).http_status(), 400);
    }
}

#[test]
fn one_cache_serves_every_row() {
    let query = helix_cypher::compile("RETURN $value =~ 'a[0-9]+' AS m").unwrap();
    let r::Operator::Project { items, .. } = &query.operators()[0] else {
        panic!("expected projection")
    };
    let regexes = r::RegexCache::default();
    let matched = ["a1", "b", "a22", "a"]
        .into_iter()
        .map(|value| {
            let parameters = BTreeMap::from([("value".to_owned(), text(value))]);
            r::Evaluation {
                row: &[],
                parameters: &parameters,
                graph: &NoGraph,
                group: None,
                max_collection_items: 1000,
                memory: r::EvaluationMemory::new(usize::MAX),
                statement_time: 0,
                regexes: &regexes,
            }
            .eval(&items[0].expression)
            .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        matched,
        [true, false, true, false].map(r::Value::Boolean).to_vec()
    );
}

/// Like STARTS WITH, a `=~` whose pattern is known to compile cannot fail, so
/// it does not stop a sibling conjunct from choosing an index source. A
/// pattern that could fail keeps the scan, which reports the error.
#[test]
fn a_pattern_known_to_compile_keeps_index_sources() {
    #[derive(Debug, PartialEq)]
    enum Source {
        All,
        Label,
        Unique,
    }
    let mut indexes = catalog::IndexCatalogSnapshot::default();
    indexes.node_eq.insert(
        catalog::ScopedPropertyKey::try_new("N", "email").unwrap(),
        catalog::NodeEqualityIndexMeta::try_new("node_eq:N:email")
            .unwrap()
            .with_uniqueness(catalog::IndexUniqueness::Unique),
    );
    let source = |text: &str, pattern: Option<helix_ast::value::PropertyValue>| {
        let mut context = context::PlannerContext {
            indexes: indexes.clone(),
            stats: context::StatsSnapshot::default()
                .with_node_label_cardinality(ir::NonEmptyString::new("N").unwrap(), 1_000_000),
            ..context::PlannerContext::default()
        };
        if let Some(value) = pattern {
            context
                .params
                .make_mut()
                .values
                .insert(ir::NonEmptyString::new("p").unwrap(), value);
        }
        let plan = r::plan(helix_cypher::compile(text).unwrap(), &context).unwrap();
        let [step] = plan.matches()[&0].sources[0].access.steps() else {
            panic!("single access step: {text}");
        };
        match step.op.node_cursor_access() {
            Some(exec::ExecNodeCursor::AllScan) => Source::All,
            Some(exec::ExecNodeCursor::LabelScan { .. }) => Source::Label,
            Some(exec::ExecNodeCursor::Unique { .. }) => Source::Unique,
            other => panic!("unexpected source {other:?}: {text}"),
        }
    };
    use helix_ast::value::PropertyValue as P;
    let unique =
        |condition: &str| format!("MATCH (n:N) WHERE n.email = 'a' AND {condition} RETURN n");
    for (condition, pattern, expected) in [
        ("n.name =~ 'a.*'", None, Source::Unique),
        ("NOT n.name =~ '(?i)A'", None, Source::Unique),
        ("(n.name =~ 'x' OR n.nick IS NULL)", None, Source::Unique),
        ("n.name =~ null", None, Source::Unique),
        ("n.name =~ 1", None, Source::Unique),
        (
            "n.name =~ $p",
            Some(P::String("a.*".into())),
            Source::Unique,
        ),
        ("n.name =~ $p", Some(P::Null), Source::Unique),
        ("n.name =~ $p", Some(P::I64(3)), Source::Unique),
        // A bound pattern that does not compile fails on every row.
        ("n.name =~ $p", Some(P::String("(".into())), Source::Label),
        // An unbound parameter or a property could hold an invalid pattern.
        ("n.name =~ $p", None, Source::Label),
        ("n.name =~ n.pattern", None, Source::Label),
        ("n.name =~ ('a' + n.suffix)", None, Source::Label),
    ] {
        let text = unique(condition);
        assert_eq!(source(&text, pattern), expected, "{text}");
    }
    // A WHERE label test names the source label only when the rest of the
    // predicate cannot fail.
    assert_eq!(
        source("MATCH (n) WHERE n:N AND n.name =~ 'a.*' RETURN n", None),
        Source::Label
    );
    assert_eq!(
        source("MATCH (n) WHERE n:N AND n.name =~ n.pattern RETURN n", None),
        Source::All
    );
}
