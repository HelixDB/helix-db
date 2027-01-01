use super::request::Request;
use super::tables::relationship_table;
use super::{operators, token_estimate, translate, Mappings, MAX_OPERATORS, MAX_TOKENS};
use helix_ast::query::QueryValue;
use helix_planner::relational::{category, detail, Span};
use proptest::prelude::*;
use sqlparser::{dialect::GenericDialect, tokenizer::Tokenizer};

fn cypher(sql: &str) -> String {
    translate(sql, &Mappings::default())
        .unwrap_or_else(|error| panic!("{sql}: {error:?}"))
        .to_string()
}

fn error(sql: &str) -> (String, String) {
    let error = translate(sql, &Mappings::default()).expect_err(sql);
    (error.category, error.detail)
}

fn assert_error(sql: &str, expected_category: &str, expected_detail: &str) {
    assert_eq!(
        error(sql),
        (expected_category.to_owned(), expected_detail.to_owned()),
        "{sql}"
    );
}

#[test]
fn relationship_tables_need_typed_middles_and_named_ends() {
    for (label, expected) in [
        (
            "Person_ACTED_IN_Movie",
            Some(("Person", "ACTED_IN", "Movie")),
        ),
        ("A_b_REL_c_d", Some(("A_b", "REL", "c_d"))),
        ("User_LIKES_Music", Some(("User", "LIKES", "Music"))),
        ("Person_KNOWS_Person", Some(("Person", "KNOWS", "Person"))),
        ("My_Table", None),
        ("ACTED_IN", None),
        ("ORDER_LINE_ITEMS", None),
        ("A_RELATED_TO_B", None),
        ("flyway_schema_history", None),
        ("test_write__c", None),
        ("a___b", None),
        ("_x_T_y", Some(("_x", "T", "y"))),
        ("x_T_", None),
        ("Person_ACTED_IN_", None),
    ] {
        assert_eq!(relationship_table(label), expected, "{label}");
    }
}

#[test]
fn mappings_match_case_insensitively() {
    let mappings = Mappings::default()
        .table("PEOPLE", "Person")
        .join_column("People.Movie_ID", "DIRECTED");
    assert_eq!(
        translate(
            "SELECT p.name FROM people p JOIN movies m ON m.id = p.movie_id",
            &mappings
        )
        .unwrap()
        .to_string(),
        "MATCH (p:Person)-[directed:DIRECTED]->(m:movies) RETURN p.name"
    );
}

#[test]
fn guards_bound_text_tokens_operators_and_nesting() {
    let large = format!("SELECT '{}'", "x".repeat(16 * 1024 * 1024));
    assert_error(&large, category::RESOURCE_LIMIT, detail::QUERY_TOO_LARGE);
    let tokens = format!("SELECT {}1", "1,".repeat(MAX_TOKENS / 2));
    assert_error(&tokens, category::RESOURCE_LIMIT, detail::TOO_MANY_TOKENS);
    let chain = |operator: &str, terms: usize| {
        format!(
            "SELECT 1 FROM t WHERE {}",
            vec!["t.a = 1"; terms].join(operator)
        )
    };
    // Each comparison is one operator and each OR another.
    assert_error(
        &chain(" OR ", MAX_OPERATORS / 2 + 1),
        category::RESOURCE_LIMIT,
        detail::EXPRESSION_DEPTH,
    );
    let flat = chain(" OR ", MAX_OPERATORS / 2);
    crate::resolve(&translate(&flat, &Mappings::default()).unwrap()).unwrap();
    // Arithmetic nests, so a long sum stops at the expression depth limit.
    let sum = format!("SELECT {}", vec!["1"; 200].join(" + "));
    assert_error(&sum, category::RESOURCE_LIMIT, detail::EXPRESSION_DEPTH);
    let nested = format!("SELECT {}1{}", "(".repeat(200), ")".repeat(200));
    assert_error(&nested, category::RESOURCE_LIMIT, detail::EXPRESSION_DEPTH);
    // Unary signs, commas and VALUES rows are not operators.
    let rows = format!(
        "INSERT INTO t (a, b) VALUES {}",
        vec!["(-1, -2)"; 5_000].join(", ")
    );
    assert!(cypher(&rows).starts_with("UNWIND [{a: -1, b: -2}"));
}

/// The largest accepted inputs translate, print and resolve, as a request
/// compiles, on a thread with tokio's default 2 MiB stack, so no request can
/// overflow a server worker's stack.
#[test]
fn accepted_inputs_fit_a_worker_stack() {
    let inputs = [
        format!(
            "SELECT 1 FROM t WHERE {}",
            vec!["t.a = 1"; MAX_OPERATORS / 2].join(" OR ")
        ),
        format!(
            "SELECT 1 FROM t WHERE {}",
            vec!["t.a"; MAX_OPERATORS].join(" AND ")
        ),
        format!("SELECT {}", vec!["1"; MAX_OPERATORS].join(" + ")),
        format!("SELECT {}", vec!["1"; MAX_OPERATORS].join(" || ")),
        format!("SELECT 1 {}", "IS NULL ".repeat(MAX_OPERATORS)),
        format!("SELECT {}1{}", "(".repeat(48), ")".repeat(48)),
        format!("SELECT {}1", "-".repeat(48)),
        format!("SELECT {}TRUE", "NOT ".repeat(48)),
        format!("SELECT x IN ({})", vec!["1"; 100_000].join(", ")),
    ];
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            for input in inputs {
                let _ = translate(&input, &Mappings::default()).map(|s| {
                    let _ = s.to_string();
                    crate::resolve(&s)
                });
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

proptest! {
    /// The estimate that guards tokenizing never undercounts sqlparser.
    #[test]
    fn token_estimate_bounds_sqlparser(text in "[a-zEXNR0-9_ ,.()'\"`*+\\-/=<>!|\n\t#@$&é²\\\\]{0,64}") {
        if let Ok(tokens) = Tokenizer::new(&GenericDialect {}, &text).tokenize() {
            prop_assert!(token_estimate(&text) >= tokens.len(), "{text}");
        }
    }
}

#[test]
fn token_estimate_bounds_quotes_and_comments() {
    for text in [
        "''``--\n",
        "--\nx",
        "a--b\n\n",
        "/* a */\n",
        "\"\"\"\"\"\"@@`<0a \t",
        "$$'$$, 1, 2, 3, ''",
        "E'a\\'b', 1, 2",
    ] {
        let tokens = Tokenizer::new(&GenericDialect {}, text).tokenize().unwrap();
        assert!(token_estimate(text) >= tokens.len(), "{text:?}");
    }
}

#[test]
fn operators_count_binary_positions_only() {
    let count = |text: &str| {
        operators(
            &Tokenizer::new(&GenericDialect {}, text)
                .tokenize_with_location()
                .unwrap(),
        )
    };
    // A sign after a word counts, since any word may be a column name.
    assert_eq!(count("SELECT -1, +2, (-3)"), 1);
    assert_eq!(count("SELECT t.last - t.last - t.top + t.end"), 3);
    assert_eq!(count("SELECT 1 - -1"), 1);
    assert_eq!(count("SELECT a AND b OR c XOR d"), 3);
    assert_eq!(
        count("SELECT x IS NULL, y LIKE 'a', z IN (1), w BETWEEN 1 AND 2"),
        5
    );
    assert_eq!(count("SELECT `and`, \"or\" FROM t"), 0);
}

#[test]
fn placeholders_are_numbered_or_named() {
    assert_eq!(
        cypher("INSERT INTO t (a, b) VALUES (?, ?), (?, ?)"),
        "UNWIND [{a: $1, b: $2}, {a: $3, b: $4}] AS properties CREATE (t:t) SET t = properties"
    );
    assert_eq!(
        cypher("SELECT $1, $name, :other"),
        "RETURN $1, $name, $other"
    );
    assert_eq!(
        cypher("SELECT t.a FROM t WHERE t.a IN (?) AND t.b IN (?, ?)"),
        "MATCH (t:t) WHERE t.a IN $1 AND t.b IN [$2, $3] RETURN t.a"
    );
}

#[test]
fn numbers_keep_their_range() {
    assert_eq!(
        cypher("SELECT 9223372036854775807, -9223372036854775808, 1.5, -2.5e3, 0.0"),
        "RETURN 9223372036854775807, -9223372036854775808, 1.5, -2500.0, 0.0"
    );
    assert_error(
        "SELECT 9223372036854775808",
        category::SYNTAX_ERROR,
        detail::INTEGER_OVERFLOW,
    );
    assert_error(
        "SELECT -9223372036854775809",
        category::SYNTAX_ERROR,
        detail::INTEGER_OVERFLOW,
    );
    assert_error(
        "SELECT 1e400",
        category::SYNTAX_ERROR,
        detail::FLOATING_POINT_OVERFLOW,
    );
    assert_eq!(cypher("SELECT -t.a FROM t"), "MATCH (t:t) RETURN -t.a");
    assert_eq!(
        cypher("SELECT +t.a, - 'x' FROM t"),
        "MATCH (t:t) RETURN t.a, -'x'"
    );
}

#[test]
fn errors_point_into_the_sql() {
    let span = |sql: &str| translate(sql, &Mappings::default()).unwrap_err().span;
    assert_eq!(span("SELECT q.x FROM t"), Some(Span { start: 7, end: 10 }));
    assert_eq!(
        span("SELECT 1;\nSELECT 2"),
        Some(Span { start: 10, end: 18 })
    );
    assert_eq!(
        span("SELECT * FROM t u v"),
        Some(Span { start: 18, end: 18 })
    );
    assert_eq!(span("SELECT * FROM"), None);
    assert_eq!(
        span("SELECT 'é', x FROM a, b"),
        Some(Span { start: 13, end: 14 })
    );
    let compiled = super::compile("SELECT toLower(1, 2)", &Mappings::default()).unwrap_err();
    assert_eq!(compiled.detail, detail::INVALID_NUMBER_OF_ARGUMENTS);
}

#[test]
fn relationship_tables_resolve_endpoints() {
    assert_eq!(
        cypher("SELECT _start.name, _end.name, v$id, v$movie_id FROM Person_ACTED_IN_Movie"),
        "MATCH (_start:Person)-[person_acted_in_movie:ACTED_IN]->(_end:Movie) \
         RETURN _start.name, _end.name, id(person_acted_in_movie), id(_end)"
    );
    assert_error(
        "SELECT Person.name FROM Person_KNOWS_Person",
        category::SYNTAX_ERROR,
        detail::AMBIGUOUS_COLUMN,
    );
    assert_error(
        "SELECT v$nobody_id FROM Person_KNOWS_Person",
        category::SYNTAX_ERROR,
        detail::UNDEFINED_VARIABLE,
    );
    assert_eq!(
        cypher("SELECT r.* FROM Person_ACTED_IN_Movie r"),
        "MATCH (_start:Person)-[r:ACTED_IN]->(_end:Movie) RETURN properties(r) AS r"
    );
    assert_error(
        "SELECT 1 FROM Person_ACTED_IN_Movie r JOIN Movie m ON m.id = r.movie",
        category::UNSUPPORTED_FEATURE,
        detail::SQL_CONSTRUCT,
    );
    assert_eq!(
        cypher("SELECT k.since, l.stars, k_end.name FROM Person_KNOWS_Person k, Person_LIKES_Movie l"),
        "MATCH (k_start:Person)-[k:KNOWS]->(k_end:Person), (l_start:Person)-[l:LIKES]->(l_end:Movie) \
         RETURN k.since, l.stars, k_end.name"
    );
    assert_error(
        "SELECT 1 FROM Person_KNOWS_Person k, Person_LIKES_Movie l, Movie k_start",
        category::SYNTAX_ERROR,
        detail::VARIABLE_ALREADY_BOUND,
    );
}

#[test]
fn joins_split_and_reject_by_rule() {
    assert_eq!(
        cypher("SELECT a.x FROM A a CROSS JOIN B b JOIN C c ON c.id = b.c_id"),
        "MATCH (a:A), (b:B)-[c_id:C_ID]->(c:C) RETURN a.x"
    );
    assert_eq!(
        cypher("SELECT a.x FROM A a JOIN B ON B.id = A.b_id"),
        "MATCH (a:A)-[b_id:B_ID]->(b:B) RETURN a.x"
    );
    assert_eq!(
        cypher("SELECT a.x FROM A a JOIN B b ON id = b_id"),
        "MATCH (a:A)-[b_id:B_ID]->(b:B) RETURN a.x"
    );
    for sql in [
        "SELECT 1 FROM A a JOIN B b USING (x, y)",
        "SELECT 1 FROM A a JOIN B b ON a.x > b.y",
        "SELECT 1 FROM A a JOIN B b ON a.x = 1",
        "SELECT 1 FROM A a RIGHT JOIN B b ON b.id = a.b",
        "SELECT 1 FROM A a FULL OUTER JOIN B b ON b.id = a.b",
        "SELECT 1 FROM (A a JOIN B b ON b.id = a.b)",
        "SELECT 1 FROM generate_series(1, 2)",
        "SELECT 1 FROM A a (x, y)",
    ] {
        assert_error(sql, category::UNSUPPORTED_FEATURE, detail::SQL_CONSTRUCT);
    }
    assert_error(
        "SELECT 1 FROM A a JOIN B b ON q.id = a.b",
        category::SYNTAX_ERROR,
        detail::UNDEFINED_VARIABLE,
    );
}

#[test]
fn row_distinctness_requires_matching_field_counts() {
    for predicate in ["IS DISTINCT FROM", "IS NOT DISTINCT FROM"] {
        assert_error(
            &format!("SELECT (1, 2) {predicate} (1, 2, 3)"),
            category::SYNTAX_ERROR,
            detail::INVALID_STATEMENT,
        );
    }
}

#[test]
fn expressions_translate_with_sql_semantics() {
    for (sql, expected) in [
        (
            "SELECT t.a IS TRUE, t.a IS NOT TRUE, t.a IS FALSE, t.a IS NOT FALSE FROM t",
            "MATCH (t:t) RETURN coalesce(t.a = TRUE, FALSE), NOT coalesce(t.a = TRUE, FALSE), \
             coalesce(t.a = FALSE, FALSE), NOT coalesce(t.a = FALSE, FALSE)",
        ),
        (
            "SELECT t.a IS DISTINCT FROM t.b, t.a IS NOT DISTINCT FROM 1 FROM t",
            "MATCH (t:t) RETURN NOT coalesce(t.a = t.b, t.a IS NULL AND t.b IS NULL), \
             coalesce(t.a = 1, t.a IS NULL AND 1 IS NULL)",
        ),
        (
            "SELECT ARRAY[1, 2], t.a NOT IN (1), NOT t.a IN (2) FROM t",
            "MATCH (t:t) RETURN [1, 2], NOT t.a IN [1], NOT t.a IN [2]",
        ),
        (
            "SELECT TRIM(LEADING ' ' FROM ' a'), TRIM(TRAILING ' ' FROM 'a '), TRIM(BOTH ' ' FROM ' a '), TRIM(' a ')",
            "RETURN ltrim(' a'), rtrim('a '), trim(' a '), trim(' a ')",
        ),
        (
            "SELECT SUBSTRING('abc' FROM 2), SUBSTRING('abc' FOR 2), substr('abc', 1)",
            "RETURN substring('abc', 1), substring('abc', 0, 2), substring('abc', 0)",
        ),
        (
            "SELECT CEIL(1.5), FLOOR(1.5), power(2, 3), mod(5, 2)",
            "RETURN ceil(1.5), floor(1.5), 2 ^ 3, 5 % 2",
        ),
        (
            "SELECT COUNT(*), Sum(1)",
            "RETURN count(*), CASE count(1) WHEN 0 THEN NULL ELSE sum(1) END",
        ),
        (
            "SELECT 1, COUNT(*)",
            "WITH count(*) AS __select_col_0 RETURN 1, __select_col_0",
        ),
        (
            "SELECT 1::varchar, TRY_CAST('1' AS INT), 1 % 2, 'a' || 1",
            "RETURN toString(1), toIntegerOrNull('1'), 1 % 2, 'a' + toString(1)",
        ),
        (
            "SELECT array_agg(t.a), stddev(t.a) FROM t",
            "MATCH (t:t) RETURN collect(t.a), stDev(t.a)",
        ),
        ("SELECT elementId(t) FROM t", "MATCH (t:t) RETURN id(t)"),
        (
            "SELECT t.a FROM t WHERE (t.a AND t.b) XOR t.c OR t.d XOR t.e",
            "MATCH (t:t) WHERE t.a AND t.b XOR t.c OR t.d XOR t.e RETURN t.a",
        ),
    ] {
        assert_eq!(cypher(sql), expected, "{sql}");
    }
    for sql in [
        "SELECT EXTRACT(SECOND FROM t.d) FROM t",
        "SELECT INTERVAL '1' DAY",
        "SELECT DATE '2020-01-01'",
        "SELECT CAST(1 AS DATE)",
        "SELECT CAST('a' AS VARCHAR FORMAT 'x')",
        "SELECT x'00'",
        "SELECT t.a SIMILAR TO 'x' FROM t",
        "SELECT t.a LIKE t.b FROM t",
        "SELECT t.a LIKE 'a\\%' FROM t",
        "SELECT t.a LIKE '%a' ESCAPE '!' FROM t",
        "SELECT row_number() OVER (ORDER BY t.a) FROM t",
        "SELECT count(*) FILTER (WHERE t.a) FROM t",
        "SELECT count(t.*) FROM t",
        "SELECT CEIL(1.5 TO DAY)",
        "SELECT TRIM('x' FROM 'xax')",
        "SELECT (1, 2)",
        "SELECT (1, 2) + (3, 4)",
        "SELECT t.a AND t.b XOR t.c FROM t",
        "SELECT NOT t.a XOR t.b FROM t",
        "SELECT t.a = t.b XOR t.c FROM t",
        "SELECT t.a ~ 'x' FROM t",
        "SELECT POSITION('a' IN 'abc')",
    ] {
        assert_error(sql, category::UNSUPPORTED_FEATURE, detail::SQL_CONSTRUCT);
    }
    assert_error(
        "SELECT pg_catalog.lower('A')",
        category::UNSUPPORTED_FEATURE,
        detail::NAMESPACED_FUNCTION,
    );
    for sql in [
        "SELECT EXISTS (SELECT 1)",
        "SELECT (SELECT 1)",
        "SELECT t.a FROM t WHERE t.a IN (SELECT 1)",
        "SELECT count((SELECT 1))",
    ] {
        assert_error(
            sql,
            category::UNSUPPORTED_FEATURE,
            detail::PROCEDURES_AND_SUBQUERIES,
        );
    }
    for sql in [
        "SELECT concat()",
        "SELECT nullif(1)",
        "SELECT nvl2(1, 2)",
        "SELECT square(1, 2)",
        "SELECT substring('a')",
        "SELECT (1, 2) = (1, 2, 3)",
    ] {
        assert_eq!(error(sql).0, category::SYNTAX_ERROR, "{sql}");
    }
}

#[test]
fn select_clauses_follow_sql() {
    for (sql, expected) in [
        (
            "SELECT t.a FROM t LIMIT 2, 5",
            "MATCH (t:t) WITH t SKIP 2 LIMIT 5 RETURN t.a",
        ),
        (
            "SELECT t.a FROM t OFFSET 3 ROWS FETCH FIRST 4 ROWS ONLY",
            "MATCH (t:t) WITH t SKIP 3 LIMIT 4 RETURN t.a",
        ),
        (
            "SELECT t.a FROM t LIMIT ? OFFSET ?",
            "MATCH (t:t) WITH t SKIP $2 LIMIT $1 RETURN t.a",
        ),
        (
            "SELECT t.a AS x FROM t ORDER BY x DESC NULLS FIRST, t.b ASC NULLS LAST",
            "MATCH (t:t) RETURN t.a AS x ORDER BY x DESC, t.b",
        ),
        (
            "SELECT ALL t.a FROM t",
            "MATCH (t:t) RETURN t.a",
        ),
        (
            "SELECT t.a, count(*) FROM t GROUP BY t.a HAVING t.a > 1 ORDER BY count(*) + 1",
            "MATCH (t:t) WITH t.a AS __select_col_0, count(*) AS __select_col_1 \
             WHERE __select_col_0 > 1 RETURN __select_col_0, __select_col_1 ORDER BY __select_col_1 + 1",
        ),
        (
            "SELECT t.a FROM t GROUP BY t.a ORDER BY max(t.b)",
            "MATCH (t:t) WITH t.a AS __select_col_0, max(t.b) AS __having_col_1 RETURN __select_col_0 ORDER BY __having_col_1",
        ),
        (
            "SELECT 1 AS one, count(*) FROM t GROUP BY t.a",
            "MATCH (t:t) WITH 1 AS one, count(*) AS __select_col_0, t.a AS __group_col_1 RETURN one, __select_col_0",
        ),
    ] {
        assert_eq!(cypher(sql), expected, "{sql}");
    }
    for (sql, expected_category, expected_detail) in [
        (
            "SELECT * FROM t GROUP BY t.a",
            category::SYNTAX_ERROR,
            detail::INVALID_AGGREGATION,
        ),
        (
            "SELECT *",
            category::SYNTAX_ERROR,
            detail::NO_VARIABLES_IN_SCOPE,
        ),
        (
            "SELECT 1 WHERE 1 = 1",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "SELECT t.a FROM t ORDER BY 3",
            category::SYNTAX_ERROR,
            detail::INVALID_STATEMENT,
        ),
        (
            "SELECT t.a FROM t GROUP BY 0",
            category::SYNTAX_ERROR,
            detail::INVALID_STATEMENT,
        ),
        (
            "SELECT * FROM t ORDER BY 1",
            category::SYNTAX_ERROR,
            detail::INVALID_STATEMENT,
        ),
        (
            "SELECT count(*) FROM t GROUP BY ROLLUP (t.a)",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "SELECT DISTINCT ON (t.a) t.a FROM t",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "SELECT t.a FROM t GROUP BY t.a HAVING t.b > 1",
            category::SYNTAX_ERROR,
            detail::INVALID_AGGREGATION,
        ),
        (
            "SELECT t.a FROM t GROUP BY t.a ORDER BY t.b",
            category::SYNTAX_ERROR,
            detail::INVALID_AGGREGATION,
        ),
        (
            "SELECT t.a FROM t ORDER BY t.a ASC NULLS FIRST",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "SELECT t.a FROM t ORDER BY t.a DESC NULLS LAST",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "SELECT t.a INTO u FROM t",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "SELECT t.a FROM t LIMIT 1 FETCH FIRST 2 ROWS ONLY",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "SELECT t.a FROM t FETCH FIRST 50 PERCENT ROWS ONLY",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "SELECT t.a FROM t FOR UPDATE",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "VALUES (1)",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "(SELECT 1)",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "SELECT 1 INTERSECT SELECT 1",
            category::UNSUPPORTED_FEATURE,
            detail::UNION,
        ),
        ("", category::SYNTAX_ERROR, detail::UNEXPECTED_END),
        (
            "SELECT FROM t",
            category::SYNTAX_ERROR,
            detail::INVALID_STATEMENT,
        ),
        (
            "SELECT a.b.c.d.e FROM t",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "SELECT x FROM t, u",
            category::SYNTAX_ERROR,
            detail::AMBIGUOUS_COLUMN,
        ),
        (
            "SELECT x",
            category::SYNTAX_ERROR,
            detail::UNDEFINED_VARIABLE,
        ),
    ] {
        assert_error(sql, expected_category, expected_detail);
    }
    assert_eq!(cypher("SELECT x.y.z FROM y"), "MATCH (y:y) RETURN y.z");
}

#[test]
fn dml_validates_targets_and_columns() {
    assert_eq!(
        cypher("UPDATE Person p NATURAL JOIN Movie m SET m.seen = TRUE WHERE p.name = 'a' RETURNING m.title"),
        "MATCH (p:Person)-->(m:Movie) WHERE p.name = 'a' SET m.seen = TRUE RETURN m.title"
    );
    assert_eq!(
        cypher("INSERT INTO properties (a, b) VALUES (1, 2), (3, 4)"),
        "UNWIND [{a: 1, b: 2}, {a: 3, b: 4}] AS row CREATE (properties:properties) SET properties = row"
    );
    assert_eq!(
        cypher("INSERT INTO Aa_KNOWS_b (Aa.x, b.y) VALUES (1, 2)"),
        "MATCH (_start:Aa {x: 1}), (_end:b {y: 2}) CREATE (_start)-[aa_knows_b:KNOWS]->(_end)"
    );
    assert_eq!(
        cypher("INSERT INTO Person_KNOWS_Person (_start.v$id, _end.v$id) VALUES (1, 2), (3, 4)"),
        "UNWIND [{start: {}, rel: {}, `end`: {}, start_id: 1, end_id: 2}, \
         {start: {}, rel: {}, `end`: {}, start_id: 3, end_id: 4}] AS properties \
         MATCH (_start:Person), (_end:Person) \
         WHERE id(_start) = properties.start_id AND id(_end) = properties.end_id \
         CREATE (_start)-[person_knows_person:KNOWS]->(_end)"
    );
    for (sql, expected_category, expected_detail) in [
        (
            "INSERT INTO t (a, a) VALUES (1, 2)",
            category::SYNTAX_ERROR,
            detail::INVALID_STATEMENT,
        ),
        (
            "INSERT INTO t (a, b) VALUES (1)",
            category::SYNTAX_ERROR,
            detail::INVALID_STATEMENT,
        ),
        (
            "INSERT INTO t (a) SELECT 1",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "INSERT INTO t (u.a) VALUES (1)",
            category::SYNTAX_ERROR,
            detail::UNDEFINED_VARIABLE,
        ),
        (
            "INSERT INTO t (a) VALUES (t.b)",
            category::SYNTAX_ERROR,
            detail::UNDEFINED_VARIABLE,
        ),
        (
            "INSERT OR REPLACE INTO t (a) VALUES (1)",
            category::UNSUPPORTED_FEATURE,
            detail::MERGE,
        ),
        (
            "REPLACE INTO t (a) VALUES (1)",
            category::UNSUPPORTED_FEATURE,
            detail::MERGE,
        ),
        (
            "INSERT INTO Aa_KNOWS_b (Aa.x, Aa_KNOWS_b.v$id, b.y) VALUES (1, 2, 3)",
            category::SYNTAX_ERROR,
            detail::INVALID_STATEMENT,
        ),
        (
            "INSERT INTO Aa_KNOWS_b (Aa.x, v$nobody_id) VALUES (1, 2)",
            category::SYNTAX_ERROR,
            detail::UNDEFINED_VARIABLE,
        ),
        (
            "INSERT INTO Aa_KNOWS_b (Aa.x, c.y) VALUES (1, 2)",
            category::SYNTAX_ERROR,
            detail::UNDEFINED_VARIABLE,
        ),
        (
            "INSERT INTO Person_KNOWS_Person (Person.x) VALUES (1)",
            category::SYNTAX_ERROR,
            detail::AMBIGUOUS_COLUMN,
        ),
        (
            "INSERT INTO Aa_KNOWS_b (Aa.x) VALUES (1)",
            category::SYNTAX_ERROR,
            detail::INVALID_STATEMENT,
        ),
        (
            "UPDATE t SET v$id = 1",
            category::SYNTAX_ERROR,
            detail::INVALID_STATEMENT,
        ),
        (
            "UPDATE t SET (a, b) = (1, 2)",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "UPDATE t SET a = 1 FROM u",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "DELETE FROM t USING u",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "DELETE FROM t RETURNING t.a",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "DELETE FROM t, u",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "TRUNCATE TABLE t, u",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "TRUNCATE TABLE t RESTART IDENTITY",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
        (
            "DROP TABLE t",
            category::UNSUPPORTED_FEATURE,
            detail::SQL_CONSTRUCT,
        ),
    ] {
        assert_error(sql, expected_category, expected_detail);
    }
}

#[test]
fn requests_decode_named_positional_and_lossless_parameters() {
    let request: Request = serde_json::from_value(serde_json::json!({
        "query": "SELECT ?, ?",
        "parameters": [1, {"$type": "integer", "value": "9223372036854775807"}],
        "query_name": "pair",
    }))
    .unwrap();
    assert_eq!(request.parameters["1"], QueryValue::I64(1));
    assert_eq!(request.parameters["2"], QueryValue::I64(i64::MAX));
    let compiled = request.compile().unwrap();
    assert_eq!(compiled.text(), "RETURN $1, $2");
    assert_eq!(compiled.query_name(), Some("pair"));
    let request: Request =
        serde_json::from_str(r#"{"query":"SELECT :a","parameters":{"a":"x"}}"#).unwrap();
    assert_eq!(request.parameters["a"], QueryValue::String("x".into()));
    for invalid in [
        r#"{"query":"SELECT 1","extra":1}"#,
        r#"{"query":"SELECT 1","parameters":5}"#,
        r#"{"query":"SELECT 1","parameters":[{"$type":"bogus","value":1}]}"#,
        r#"{"query":"SELECT 1","mappings":{"labels":{}}}"#,
    ] {
        assert!(
            serde_json::from_str::<Request>(invalid).is_err(),
            "{invalid}"
        );
    }
    assert_eq!(
        Request::new("SELECT 1 UNION SELECT 2")
            .compile()
            .unwrap_err()
            .detail,
        detail::UNION
    );
    assert_eq!(
        Request::new("SELECT sqrt(1)").compile().unwrap_err().detail,
        detail::FUNCTION
    );
}

proptest! {
    /// Constant-time location lookups agree with walking the text.
    #[test]
    fn locations_convert_to_byte_offsets(text in "[a-cé€😀\n]{0,300}") {
        let lines = super::Lines::new(&text);
        for (number, line) in text.split('\n').enumerate() {
            let start = text.split('\n').take(number).map(|l| l.len() + 1).sum::<usize>();
            for (column, (offset, _)) in line.char_indices().chain([(line.len(), ' ')]).enumerate() {
                let location = sqlparser::tokenizer::Location {
                    line: number as u64 + 1,
                    column: column as u64 + 1,
                };
                prop_assert_eq!(lines.offset(location), Some(start + offset));
            }
        }
    }
}

/// Wide and long statements translate in time linear in their size:
/// lookups, grouping checks and span conversion are indexed.
#[test]
fn wide_statements_translate_in_linear_time() {
    let started = std::time::Instant::now();
    let columns: Vec<String> = (0..4_000).map(|i| format!("t.c{i}")).collect();
    let grouped = format!(
        "SELECT {}, count(*) FROM t GROUP BY {}",
        columns.join(", "),
        columns.join(", ")
    );
    assert!(cypher(&grouped).starts_with("MATCH (t:t) RETURN t.c0, t.c1"));
    let hidden = format!(
        "SELECT count(*) FROM t GROUP BY {} HAVING count(*) > 1 ORDER BY 1",
        columns.join(", ")
    );
    assert!(cypher(&hidden).contains("__group_col_4000"));
    let tables: Vec<String> = (0..4_000).map(|i| format!("t{i}")).collect();
    let joined = format!(
        "SELECT {} FROM {}",
        tables
            .iter()
            .map(|t| format!("{t}.x"))
            .collect::<Vec<_>>()
            .join(", "),
        tables.join(", ")
    );
    assert!(cypher(&joined).starts_with("MATCH (t0:t0), (t1:t1)"));
    // One long line with multibyte text and many nodes.
    let long = format!("SELECT 'é€😀', {}", vec!["1"; 150_000].join(", "));
    assert!(translate(&long, &Mappings::default()).is_ok());
    assert!(
        started.elapsed() < std::time::Duration::from_secs(20),
        "took {:?}",
        started.elapsed()
    );
}

/// Keyword infix operators chain left-deep like symbols, so they count
/// toward the operator budget, and the largest accepted chains fit a
/// worker's stack.
#[test]
fn keyword_operators_are_bounded() {
    for chain in [
        "OVERLAPS 1 ",
        "SIMILAR TO 'a' ",
        "AT TIME ZONE 'UTC' ",
        "MEMBER OF (1) ",
    ] {
        let over = format!("SELECT 1 {}", chain.repeat(MAX_OPERATORS + 1));
        assert_error(&over, category::RESOURCE_LIMIT, detail::EXPRESSION_DEPTH);
    }
    let inputs: Vec<String> = ["OVERLAPS 1 ", "SIMILAR TO 'a' ", "REGEXP 'a' ", "DIV 1 "]
        .iter()
        .map(|chain| format!("SELECT 1 {}", chain.repeat(MAX_OPERATORS / 2)))
        .collect();
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            for input in inputs {
                let _ = translate(&input, &Mappings::default());
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

/// SQL forms that repeat an operand share a copy budget, so nesting them
/// cannot grow the translated tree exponentially.
#[test]
fn repeated_operands_cannot_grow_exponentially() {
    let nest = |open: &str, close: &str, levels: usize| {
        format!("SELECT {}1{}", open.repeat(levels), close.repeat(levels))
    };
    for sql in [
        nest("square(", ")", 40),
        nest("nullif(", ", 2)", 30),
        nest("(", " BETWEEN 0 AND 1)", 30),
        nest("(", " IS DISTINCT FROM 1)", 30),
    ] {
        let error = translate(&sql, &Mappings::default()).unwrap_err();
        assert_eq!(error.category, category::RESOURCE_LIMIT, "{sql}");
    }
    let alias = "SELECT t.a + t.b AS x, count(*) FROM t GROUP BY ";
    let many = format!("{alias}{}", vec!["x"; 100_000].join(", "));
    assert_error(&many, category::RESOURCE_LIMIT, detail::QUERY_TOO_LARGE);
    assert_eq!(
        cypher("SELECT square(t.a), nullif(t.a, 1), t.a BETWEEN 1 AND 2 FROM t"),
        "MATCH (t:t) RETURN t.a * t.a, CASE WHEN t.a = 1 THEN NULL ELSE t.a END, 1 <= t.a AND t.a <= 2"
    );
}

/// Copies weigh their text as well as their nodes, so repeating a reference
/// to one long literal cannot copy it without bound.
#[test]
fn copies_of_long_literals_share_the_budget() {
    let literal = "x".repeat(1 << 20);
    let grouped = |references: usize| {
        format!(
            "SELECT '{literal}' AS a, count(*) FROM t GROUP BY {}",
            vec!["a"; references].join(", ")
        )
    };
    assert!(translate(&grouped(4), &Mappings::default()).is_ok());
    assert_error(
        &grouped(20),
        category::RESOURCE_LIMIT,
        detail::QUERY_TOO_LARGE,
    );
}

/// Grouping compares every level of a deep expression by its text, which
/// reprints its innermost parts; that printing has its own budget.
#[test]
fn comparing_deep_grouped_expressions_is_bounded() {
    let literal = "x".repeat(2 << 20);
    let having = |levels: usize| {
        format!(
            "SELECT t.a, count(*) FROM t GROUP BY t.a HAVING count(*) = {}'{literal}'{}",
            "f(".repeat(levels),
            ")".repeat(levels)
        )
    };
    assert!(translate(&having(10), &Mappings::default()).is_ok());
    assert_error(
        &having(40),
        category::RESOURCE_LIMIT,
        detail::QUERY_TOO_LARGE,
    );
}

#[test]
fn at_sign_names_are_parameters_unless_quoted() {
    assert_eq!(
        cypher("SELECT t.a FROM t WHERE t.a = @a AND t.\"@b\" = 1"),
        "MATCH (t:t) WHERE t.a = $a AND t.`@b` = 1 RETURN t.a"
    );
    assert_error(
        "SELECT @",
        category::SYNTAX_ERROR,
        detail::UNEXPECTED_SYNTAX,
    );
}

/// Every reference to a mapped table copies its label, so a long mapped
/// label referenced many times counts against the copy budget.
#[test]
fn mapped_names_count_against_the_copy_budget() {
    let label = "L".repeat(1 << 20);
    let references = |count: usize| {
        format!(
            "SELECT 1 FROM {}",
            (0..count)
                .map(|i| format!("t a{i}"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    let mappings = Mappings::default().table("t", label.as_str());
    assert!(translate(&references(2), &mappings).is_ok());
    let error = translate(&references(1_000), &mappings).unwrap_err();
    assert_eq!(
        (error.category.as_str(), error.detail.as_str()),
        (category::RESOURCE_LIMIT, detail::QUERY_TOO_LARGE)
    );
    let joins = Mappings::default().join_column("t.r", label.as_str());
    let joined = |count: usize| {
        format!(
            "SELECT 1 FROM {}",
            (0..count)
                .map(|i| format!("t a{i} JOIN u b{i} ON b{i}.id = a{i}.r"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    assert!(translate(&joined(2), &joins).is_ok());
    let error = translate(&joined(10), &joins).unwrap_err();
    assert_eq!(
        (error.category.as_str(), error.detail.as_str()),
        (category::RESOURCE_LIMIT, detail::QUERY_TOO_LARGE)
    );
}

/// Grouped columns named by their SQL text keep that text, and any literal
/// in it, out of the printed statement that telemetry records.
#[test]
fn grouped_column_names_keep_literals_out_of_the_statement() {
    let sql = "SELECT count(*) + length('my-secret'), p.city FROM Person p \
               GROUP BY p.city, p.dept HAVING count(*) > 0";
    let statement = translate(sql, &Mappings::default()).unwrap();
    let printed = statement.to_string();
    let redacted = crate::redact_literals(&printed).unwrap();
    assert!(!redacted.contains("my-secret"), "{redacted}");
    let query = crate::resolve(&statement).unwrap();
    let names: Vec<&str> = query
        .returns()
        .iter()
        .map(|(name, _)| name.as_str())
        .collect();
    assert_eq!(names, ["count(*) + length('my-secret')", "p.city"]);
    // A DISTINCT result with such a column orders before its names change.
    let ordered = "SELECT DISTINCT count(*) FROM Person p GROUP BY p.dept ORDER BY count(*)";
    let statement = translate(ordered, &Mappings::default()).unwrap();
    assert_eq!(
        statement.to_string(),
        "MATCH (p:Person) WITH count(*) AS __select_col_0, p.dept AS __group_col_1 \
         WITH DISTINCT __select_col_0 ORDER BY __select_col_0 RETURN __select_col_0"
    );
    let query = crate::resolve(&statement).unwrap();
    assert_eq!(query.returns()[0].0, "count(*)");
}

/// Helper names skip every name the statement already uses.
#[test]
fn helper_names_avoid_names_in_use() {
    for sql in [
        "SELECT count(*) AS __group_col_0 FROM Person p GROUP BY p.dept",
        "SELECT count(*), max(p.a) AS __select_col_0 FROM Person p GROUP BY p.dept",
        "SELECT p.dept FROM Person __select_col_0, Person p GROUP BY p.dept HAVING count(*) > 1",
        "UPDATE Person __set_0 SET a = __set_0.b, b = __set_0.a",
    ] {
        let statement =
            translate(sql, &Mappings::default()).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        crate::resolve(&statement).unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    assert_eq!(
        cypher("UPDATE Person __set_0 SET a = __set_0.b, b = __set_0.a"),
        "MATCH (__set_0:Person) WITH __set_0, __set_0.b AS __set_1, __set_0.a AS __set_2 \
         SET __set_0.a = __set_1, __set_0.b = __set_2"
    );
}

/// A global aggregate leaves its constants out of the grouping WITH, so
/// HAVING reads a constant's alias as its value.
#[test]
fn having_reads_constant_aliases_of_global_aggregates() {
    let sql = "SELECT 1 AS x, count(*) FROM Person p HAVING x = 1";
    assert_eq!(
        cypher(sql),
        "MATCH (p:Person) WITH count(*) AS __select_col_0 WHERE 1 = 1 RETURN 1 AS x, __select_col_0"
    );
    crate::resolve(&translate(sql, &Mappings::default()).unwrap()).unwrap();
}

#[test]
fn concatenation_joins_strings() {
    assert_eq!(
        cypher("SELECT CONCAT(t.a, 'x', t.b), t.a || t.b || 'c', 'x' || 1 FROM t"),
        "MATCH (t:t) RETURN coalesce(toString(t.a), '') + ('x' + coalesce(toString(t.b), '')), \
         toString(t.a) + toString(t.b) + 'c', 'x' + toString(1)"
    );
}

#[test]
fn join_relationship_variables_stay_unique() {
    assert_eq!(
        cypher("SELECT * FROM Person p JOIN Company company ON company.id = p.company"),
        "MATCH (p:Person)-[company_2:COMPANY]->(company:Company) RETURN *"
    );
    assert_eq!(
        cypher("SELECT 1 FROM A a JOIN B b ON b.id = a.r, C c JOIN D d ON d.id = c.r"),
        "MATCH (a:A)-[r:R]->(b:B), (c:C)-[r_2:R]->(d:D) RETURN 1"
    );
    assert_eq!(
        cypher("SELECT directed.since FROM Person p JOIN Movie m ON m.id = p.directed"),
        "MATCH (p:Person)-[directed:DIRECTED]->(m:Movie) RETURN directed.since"
    );
}

#[test]
fn names_resolve_like_sql() {
    assert_eq!(
        cypher("SELECT p.name AS N FROM Person p ORDER BY n"),
        "MATCH (p:Person) RETURN p.name AS N ORDER BY N"
    );
    assert_eq!(
        cypher("SELECT count(*) AS Cnt FROM t GROUP BY t.a HAVING cnt > 1"),
        "MATCH (t:t) WITH count(*) AS Cnt, t.a AS __group_col_0 WHERE Cnt > 1 RETURN Cnt"
    );
    assert_eq!(
        cypher("SELECT name, name FROM Person"),
        "MATCH (person:Person) RETURN person.name AS name, person.name AS name_2"
    );
    for sql in [
        "SELECT v$person_id FROM Person a, Person b",
        "SELECT v$person_id FROM Person_KNOWS_Person",
    ] {
        assert_error(sql, category::SYNTAX_ERROR, detail::AMBIGUOUS_COLUMN);
    }
    // Mappings index once per statement, however many entries they hold.
    let mut mappings = Mappings::default();
    for i in 0..100_000 {
        mappings
            .tables
            .insert(format!("table{i}"), format!("Label{i}"));
    }
    let started = std::time::Instant::now();
    let tables: Vec<String> = (0..2_000).map(|i| format!("TABLE{i} t{i}")).collect();
    let statement = translate(&format!("SELECT 1 FROM {}", tables.join(", ")), &mappings).unwrap();
    assert!(statement
        .to_string()
        .starts_with("MATCH (t0:Label0), (t1:Label1)"));
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
}

#[test]
fn grouping_follows_sql_without_aggregates_and_for_whole_inputs() {
    for (sql, expected) in [
        (
            "SELECT p.city FROM Person p GROUP BY p.city",
            "MATCH (p:Person) RETURN DISTINCT p.city",
        ),
        (
            "SELECT p.city FROM Person p GROUP BY p.city, p.dept",
            "MATCH (p:Person) WITH DISTINCT p.city AS __select_col_0, p.dept AS __group_col_1 RETURN __select_col_0",
        ),
        (
            "SELECT p.city FROM Person p GROUP BY p.city HAVING p.city <> 'x'",
            "MATCH (p:Person) WITH DISTINCT p.city AS __select_col_0 WHERE __select_col_0 <> 'x' RETURN __select_col_0",
        ),
        (
            "SELECT 'total', ?, count(*) FROM Person p",
            "MATCH (p:Person) WITH count(*) AS __select_col_0 RETURN 'total', $1, __select_col_0",
        ),
        (
            "SELECT 1 AS one, count(*) FROM t HAVING count(*) >= 0",
            "MATCH (t:t) WITH count(*) AS __select_col_0 WHERE __select_col_0 >= 0 RETURN 1 AS one, __select_col_0",
        ),
    ] {
        assert_eq!(cypher(sql), expected, "{sql}");
    }
    assert_error(
        "SELECT 1 FROM t HAVING 1 = 1",
        category::SYNTAX_ERROR,
        detail::INVALID_AGGREGATION,
    );
}

#[test]
fn updates_read_the_row_before_the_update() {
    assert_eq!(
        cypher("UPDATE Person p SET a = p.b, b = p.a WHERE p.x = 1"),
        "MATCH (p:Person) WHERE p.x = 1 WITH p, p.b AS __set_0, p.a AS __set_1 \
         SET p.a = __set_0, p.b = __set_1"
    );
    assert_eq!(
        cypher("UPDATE Person p SET a = 1, b = 2"),
        "MATCH (p:Person) SET p.a = 1, p.b = 2"
    );
}

#[test]
fn shorthand_and_placeholders_are_unambiguous() {
    assert_eq!(
        cypher("INSERT INTO Person_RATED_Movie (_start.name, _end.title, movie_year, stars) VALUES ('a', 'b', 1999, 5)"),
        "MATCH (_start:Person {name: 'a'}), (_end:Movie {title: 'b', year: 1999}) \
         CREATE (_start)-[person_rated_movie:RATED {stars: 5}]->(_end)"
    );
    assert_eq!(
        cypher("UPDATE Person_RATED_Movie SET movie_year = 2000, stars = 4"),
        "MATCH (_start:Person)-[person_rated_movie:RATED]->(_end:Movie) SET _end.year = 2000, person_rated_movie.stars = 4"
    );
    for sql in [
        "SELECT person_name FROM Person_KNOWS_Person",
        "INSERT INTO Person_KNOWS_Person (person_name, _end.x) VALUES (1, 2)",
        "SELECT customer_id FROM Customers c JOIN Orders o ON c.id = o.customer_id",
    ] {
        assert_error(sql, category::SYNTAX_ERROR, detail::AMBIGUOUS_COLUMN);
    }
    for sql in ["SELECT $1, ?", "SELECT ?, :2"] {
        assert_error(sql, category::SYNTAX_ERROR, detail::INVALID_PARAMETER);
    }
    assert_eq!(
        cypher("SELECT customer_id.since FROM Customers c JOIN Orders o ON c.id = o.customer_id"),
        "MATCH (c:Customers)<-[customer_id:CUSTOMER_ID]-(o:Orders) RETURN customer_id.since"
    );
}

/// Rare SQL forms: each translates, or fails with the error its rule names.
#[test]
fn rare_forms_follow_their_rules() {
    let probe = |sql: &str| match translate(sql, &Mappings::default()) {
        Ok(statement) => format!("ok {statement}"),
        Err(error) => format!("{} {}", error.category, error.detail),
    };
    for (sql, expected) in [
        ("SELECT CURRENT_TIMESTAMP", "ok RETURN datetime()"),
        // The clock's one argument is a fractional-seconds precision, which
        // rounds it; a datetime holds milliseconds, so 3 to 6 change nothing.
        (
            "SELECT CURRENT_TIMESTAMP(3), NOW(6), NOW()",
            "ok RETURN datetime(), datetime(), datetime()",
        ),
        (
            "SELECT CURRENT_TIMESTAMP(0), NOW(2)",
            "ok RETURN datetime({epochMillis: (timestamp() + 500) / 1000 * 1000}), \
             datetime({epochMillis: (timestamp() + 5) / 10 * 10})",
        ),
        (
            "SELECT NOW('2020-01-01')",
            "argument_error invalid_argument_type",
        ),
        (
            "SELECT CURRENT_TIMESTAMP(7)",
            "argument_error invalid_argument_type",
        ),
        (
            "SELECT CURRENT_TIMESTAMP(-1)",
            "argument_error invalid_argument_type",
        ),
        (
            "SELECT NOW(t.p) FROM t",
            "argument_error invalid_argument_type",
        ),
        (
            "SELECT NOW(3, 3)",
            "syntax_error invalid_number_of_arguments",
        ),
        // A safe cast is null where the plain cast fails, for every type.
        (
            "SELECT TRY_CAST(t.a AS TIMESTAMP), SAFE_CAST(t.a AS INT), TRY_CAST(t.a AS FLOAT), \
             TRY_CAST(t.a AS BOOLEAN), SAFE_CAST(t.a AS TEXT) FROM t",
            "ok MATCH (t:t) RETURN datetimeOrNull(t.a), toIntegerOrNull(t.a), toFloatOrNull(t.a), \
             toBooleanOrNull(t.a), toStringOrNull(t.a)",
        ),
        (
            "SELECT CAST(t.a AS TIMESTAMP), t.a::INT FROM t",
            "ok MATCH (t:t) RETURN datetime(t.a), toInteger(t.a)",
        ),
        (
            "SELECT TRY_CAST(t.a AS DATE) FROM t",
            "unsupported_feature sql_construct",
        ),
        // EXTRACT reads a field only from a datetime.
        (
            "SELECT EXTRACT(YEAR FROM t.a) FROM t",
            "ok MATCH (t:t) RETURN requireDatetime(t.a).year",
        ),
        (
            "SELECT ARRAY(SELECT 1)",
            "unsupported_feature procedures_and_subqueries",
        ),
        (
            "SELECT string_agg(t.a, ',' ORDER BY t.a) FROM t",
            "unsupported_feature sql_construct",
        ),
        (
            "SELECT `substring`('abc', 2), `substr`('abc', 2, 1)",
            "ok RETURN substring('abc', 1), substring('abc', 1, 1)",
        ),
        (
            "SELECT E'a\\nb', N'x', $$dollar$$, U&'\\0061'",
            "ok RETURN 'a\\nb', 'x', 'dollar', 'a'",
        ),
        ("SELECT 'abc", "syntax_error unexpected_syntax"),
        (
            "INSERT INTO Person_RATED_Movie (person_name, movie_title) VALUES ('a', 'b')",
            "ok MATCH (_start:Person {name: 'a'}), (_end:Movie {title: 'b'}) \
             CREATE (_start)-[person_rated_movie:RATED]->(_end)",
        ),
        (
            "INSERT INTO Person_KNOWS_Person (v$person_id, _end.x) VALUES (1, 2)",
            "syntax_error ambiguous_column",
        ),
        (
            "UPDATE t SET a = 1 LIMIT 1",
            "unsupported_feature sql_construct",
        ),
        (
            "DELETE FROM t JOIN u ON u.id = t.u",
            "unsupported_feature sql_construct",
        ),
        (
            "SELECT TOP 1 t.a FROM t FETCH FIRST 1 ROWS ONLY",
            "unsupported_feature sql_construct",
        ),
        (
            "SELECT TOP (5) t.a FROM t",
            "ok MATCH (t:t) WITH t LIMIT 5 RETURN t.a",
        ),
        (
            "SELECT TOP 18446744073709551615 t.a FROM t",
            "syntax_error integer_overflow",
        ),
        (
            "SELECT t.a FROM t GROUP BY ALL",
            "unsupported_feature sql_construct",
        ),
        (
            "SELECT t.a FROM t GROUP BY t.a WITH ROLLUP",
            "unsupported_feature sql_construct",
        ),
        (
            "SELECT * FROM t GROUP BY 1",
            "syntax_error invalid_aggregation",
        ),
        (
            "SELECT p.v$id FROM Person p",
            "ok MATCH (p:Person) RETURN id(p)",
        ),
        (
            "SELECT * FROM t WITH (NOLOCK)",
            "unsupported_feature sql_construct",
        ),
        (
            "SELECT p.name FROM Person p JOIN Person_ACTED_IN_Movie r ON r.p = p.id \
             JOIN Movie m ON m.id = r.m",
            "ok MATCH (p:Person)-[r:ACTED_IN]->(m:Movie) RETURN p.name",
        ),
        (
            "SELECT * FROM a JOIN b",
            "unsupported_feature sql_construct",
        ),
        (
            "SELECT * FROM a CROSS APPLY b",
            "unsupported_feature sql_construct",
        ),
        (
            "SELECT * FROM a LEFT SEMI JOIN b ON b.id = a.b",
            "unsupported_feature sql_construct",
        ),
    ] {
        assert_eq!(probe(sql), expected, "{sql}");
    }
}

#[test]
fn helpers_stay_out_of_results_and_names_stay_unique() {
    for (sql, expected) in [
        (
            "UPDATE Person p SET a = p.b, b = p.a RETURNING *",
            "MATCH (p:Person) WITH p, p.b AS __set_0, p.a AS __set_1 \
             SET p.a = __set_0, p.b = __set_1 WITH p RETURN *",
        ),
        (
            "INSERT INTO Person (name) VALUES ('a'), ('b') RETURNING *",
            "UNWIND [{name: 'a'}, {name: 'b'}] AS properties CREATE (person:Person) \
             SET person = properties WITH person RETURN *",
        ),
        (
            "INSERT INTO Person (name) VALUES ('a') RETURNING *",
            "CREATE (person:Person {name: 'a'}) RETURN *",
        ),
        (
            "SELECT p, p FROM Person p",
            "MATCH (p:Person) RETURN p, p AS p_2",
        ),
        (
            "SELECT V$PERSON_ID FROM Person",
            "MATCH (person:Person) RETURN id(person)",
        ),
        (
            "SELECT SUBSTRING('abc' FROM 0 FOR 3), SUBSTRING('abc', -1), \
             SUBSTRING('abc' FROM -5 FOR 3), SUBSTRING('abc' FROM 0 FOR t.n) FROM t",
            "MATCH (t:t) RETURN substring('abc', 0, 2), substring('abc', 0), \
             substring('abc', 0, 0), substring('abc', 0, t.n - 1)",
        ),
    ] {
        assert_eq!(cypher(sql), expected, "{sql}");
    }
    for sql in [
        "SELECT count(*) AS c FROM Person p GROUP BY c",
        "SELECT count(*) FROM Person p GROUP BY 1",
    ] {
        assert_error(sql, category::SYNTAX_ERROR, detail::INVALID_AGGREGATION);
    }
}

/// A window without DISTINCT or grouping applies to the table variables
/// before RETURN reads columns; ORDER BY reads aliases as their expressions.
#[test]
fn windows_apply_before_columns_are_read() {
    for (sql, expected) in [
        (
            "SELECT u.name AS name FROM User u WHERE u.active ORDER BY name DESC LIMIT 10",
            "MATCH (u:User) WHERE u.active WITH u ORDER BY u.name DESC LIMIT 10 RETURN u.name AS name",
        ),
        (
            "SELECT * FROM User u NATURAL JOIN FOLLOWS NATURAL JOIN User f ORDER BY f.name LIMIT 3",
            "MATCH (u:User)-[follows:FOLLOWS]->(f:User) WITH u, follows, f ORDER BY f.name LIMIT 3 RETURN *",
        ),
        (
            "SELECT u.a + 1 AS x FROM User u ORDER BY x OFFSET 2",
            "MATCH (u:User) WITH u ORDER BY u.a + 1 SKIP 2 RETURN u.a + 1 AS x",
        ),
        (
            "SELECT DISTINCT u.name FROM User u LIMIT 5",
            "MATCH (u:User) RETURN DISTINCT u.name LIMIT 5",
        ),
        (
            "SELECT u.name AS u FROM User u LIMIT 5",
            "MATCH (u:User) RETURN u.name AS u LIMIT 5",
        ),
        ("SELECT 1 LIMIT 1", "RETURN 1 LIMIT 1"),
        (
            "SELECT u.name FROM User u, Post p LIMIT 2",
            "MATCH (u:User), (p:Post) WITH u, p LIMIT 2 RETURN u.name",
        ),
    ] {
        assert_eq!(cypher(sql), expected, "{sql}");
    }
    assert_error(
        "SELECT * FROM User u ORDER BY 1 LIMIT 3",
        category::SYNTAX_ERROR,
        detail::INVALID_STATEMENT,
    );
}

#[test]
fn bare_words_naming_a_table_are_the_table() {
    assert_eq!(
        cypher("INSERT INTO User (name) VALUES ('a'), ('b') RETURNING id(user) AS id"),
        "UNWIND [{name: 'a'}, {name: 'b'}] AS properties CREATE (user:User) \
         SET user = properties WITH user RETURN id(user) AS id"
    );
    assert_eq!(
        cypher("SELECT user, user.name FROM User WHERE user.name = 'a'"),
        "MATCH (user:User) WHERE user.name = 'a' RETURN user, user.name"
    );
    // Without such a table, the word stays a function for the binder to judge.
    assert_eq!(cypher("SELECT user"), "RETURN user()");
}
