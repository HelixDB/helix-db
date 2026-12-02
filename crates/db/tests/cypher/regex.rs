//! Cypher `=~` over stored values: the same rows whichever source the
//! planner picks, the same rows as native `matches` with the pattern anchored
//! as `\A(?:p)\z`, and errors for invalid patterns.
use super::{database, run};
use db::cypher;
use helix_ast::{batch, expr::Predicate, grep::GrepPattern, query, traversal};
use serde_json::json;
use std::collections::BTreeMap;

fn request(text: &str, parameters: serde_json::Value) -> cypher::Request {
    serde_json::from_value(json!({"query": text, "parameters": parameters})).unwrap()
}

/// The `key` of every `Doc` row, in key order.
async fn keys(db: &db::HelixDB, text: &str, pattern: &str) -> Vec<i64> {
    db.cypher(request(text, json!({"p": pattern})))
        .await
        .unwrap_or_else(|error| panic!("{text} with {pattern:?}: {error}"))
        .rows
        .into_iter()
        .map(|row| row[0].as_i64().unwrap())
        .collect()
}

#[tokio::test]
async fn regex_match_agrees_across_sources_and_with_native_matches() {
    let db = database().await;
    // Key 5 holds an integer and key 6 has no name.
    run(
        &db,
        "UNWIND [
            {key: 1, name: 'NCT01234567'}, {key: 2, name: 'nct01234567'},
            {key: 3, name: 'NCT0123'}, {key: 4, name: 'BRCA1 c.68_69delAG'},
            {key: 5, name: 7}, {key: 6}, {key: 7, name: ''},
            {key: 8, name: 'é😀'}, {key: 9, name: 'line1\\nline2'}, {key: 10, name: 'K'}
        ] AS row CREATE (:Doc {key: row.key, name: row.name})",
    )
    .await;
    run(&db, "CREATE (:Other {key: 11, name: 'NCT01234567'})").await;
    let ids: BTreeMap<i64, u64> = run(&db, "MATCH (d:Doc) RETURN d.key, id(d)")
        .await
        .rows
        .into_iter()
        .map(|row| (row[0].as_i64().unwrap(), row[1].as_u64().unwrap()))
        .collect();
    let id_list = ids
        .values()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    // Every MATCH below reads the same `Doc` rows. A pattern known to compile
    // cannot fail, so the first two keep their point-read or label source;
    // `$p + ''` could fail, so its MATCH scans and filters above the scan.
    let queries = [
        format!(
            "MATCH (d:Doc) WHERE id(d) IN [{id_list}] AND d.name =~ $p RETURN d.key AS k ORDER BY k"
        ),
        "MATCH (d:Doc) WHERE d.name =~ $p RETURN d.key AS k ORDER BY k".to_owned(),
        "MATCH (d) WHERE d:Doc AND d.name =~ ($p + '') RETURN d.key AS k ORDER BY k".to_owned(),
        "MATCH (d:Doc) WITH d, d.name AS name WHERE name =~ $p RETURN d.key AS k ORDER BY k"
            .to_owned(),
    ];
    for (pattern, expected) in [
        (r"NCT\d{8}", vec![1]),
        (r"(?i)nct\d{8}", vec![1, 2]),
        (r".*c\.\d+_\d+del[ACGT]+", vec![4]),
        // The whole value must match.
        ("NCT", vec![]),
        ("..", vec![8]),
        ("line1.line2", vec![]),
        ("(?s)line1.line2", vec![9]),
        ("(?i)k", vec![10]),
        ("", vec![7]),
        (".*", vec![1, 2, 3, 4, 7, 8, 10]),
    ] {
        for query in &queries {
            assert_eq!(
                keys(&db, query, pattern).await,
                expected,
                "{query} {pattern:?}"
            );
        }
        // Null and non-string names are neither matches nor non-matches.
        let negated = keys(
            &db,
            "MATCH (d:Doc) WHERE NOT d.name =~ $p RETURN d.key AS k ORDER BY k",
            pattern,
        )
        .await;
        let strings = [1, 2, 3, 4, 7, 8, 9, 10];
        assert_eq!(
            negated,
            strings
                .into_iter()
                .filter(|key| !expected.contains(key))
                .collect::<Vec<_>>(),
            "NOT {pattern:?}"
        );
        // Native `matches` searches unanchored and rejects patterns that can
        // match the empty string, so only those that cannot are compared.
        if pattern.is_empty() || pattern == ".*" {
            continue;
        }
        let native = db
            .query(query::QueryRequest::read(
                batch::read_batch()
                    .var_as(
                        "rows",
                        traversal::g().n_where(Predicate::and(vec![
                            Predicate::eq("$label", "Doc"),
                            Predicate::matches(
                                "name",
                                GrepPattern::regex(format!(r"\A(?:{pattern})\z")),
                            ),
                        ])),
                    )
                    .returning(["rows"]),
            ))
            .await
            .unwrap();
        let mut native = native["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["$id"].as_u64().unwrap())
            .collect::<Vec<_>>();
        native.sort_unstable();
        let mut cypher = expected.iter().map(|key| ids[key]).collect::<Vec<_>>();
        cypher.sort_unstable();
        assert_eq!(native, cypher, "native {pattern:?}");
    }
}

/// An invalid pattern fails the statement before any row is read, with the
/// binder's `syntax_error:compile:invalid_regex`, whether it is a literal or a
/// bound string parameter, in every position, under every terminal, and
/// whether or not any row reaches it.
#[tokio::test]
async fn invalid_literal_and_bound_patterns_fail_up_front_whatever_the_rows() {
    let db = database().await;
    run(&db, "CREATE (:Doc {name: 'a'}), (:Doc {name: 7}), (:Doc)").await;
    // `Doc` has rows, `Empty` has none.
    for label in ["Doc", "Empty"] {
        for (source, pattern, parameters) in [
            ("literal", "'('", json!({})),
            ("param", "$p", json!({"p": "("})),
            ("param", "$p", json!({"p": "[z-a]"})),
            ("map_param", "$m.p", json!({"m": {"p": "("}})),
        ] {
            for text in [
                format!("MATCH (d:{label}) WHERE d.name =~ {pattern} RETURN d"),
                // A value that is not a string still checks the pattern.
                format!("MATCH (d:{label}) WHERE d.missing =~ {pattern} RETURN d"),
                format!("MATCH (d:{label}) WHERE d.name =~ {pattern} RETURN count(d)"),
                format!("MATCH (d:{label}) WHERE d.name =~ {pattern} RETURN d LIMIT 0"),
                format!("MATCH (d:{label}) RETURN d.name =~ {pattern} AS m"),
                // A variable projected from a parameter carries its value.
                format!("WITH {pattern} AS p MATCH (d:{label}) WHERE d.name =~ p RETURN d"),
            ]
            .into_iter()
            // A variable projected from a literal is not a literal pattern:
            // like any computed pattern it is checked per row (below).
            .filter(|text| source != "literal" || !text.starts_with("WITH"))
            {
                let error = db
                    .cypher(request(&text, parameters.clone()))
                    .await
                    .err()
                    .unwrap_or_else(|| panic!("{source}: {text} must fail"))
                    .to_string();
                assert!(
                    error.contains("syntax_error") && error.contains("invalid_regex"),
                    "{source}: {text}: {error}"
                );
                let explain = db
                    .explain_cypher(request(&text, parameters.clone()))
                    .await
                    .err()
                    .unwrap_or_else(|| panic!("explain {source}: {text} must fail"))
                    .to_string();
                assert!(explain.contains("invalid_regex"), "{text}: {explain}");
            }
        }
    }

    // A valid bound pattern and a non-string one (whose `=~` is null) run.
    for parameters in [json!({"p": "a"}), json!({"p": 7}), json!({"p": null})] {
        for label in ["Doc", "Empty"] {
            let text = format!("MATCH (d:{label}) WHERE d.name =~ $p RETURN count(d)");
            let rows = db
                .cypher(request(&text, parameters.clone()))
                .await
                .unwrap_or_else(|error| panic!("{text} {parameters}: {error}"))
                .rows;
            let expected = i64::from(label == "Doc" && parameters == json!({"p": "a"}));
            assert_eq!(rows, vec![vec![json!(expected)]], "{text} {parameters}");
        }
    }

    // A pattern computed by an expression is known only per row: it fails
    // when a row reaches it, with the runtime `argument_error`.
    let computed = "MATCH (d:Doc) WHERE d.name =~ ($p + '') RETURN d";
    let error = db
        .cypher(request(computed, json!({"p": "("})))
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("argument_error") && error.contains("invalid_regex"),
        "{error}"
    );
}
