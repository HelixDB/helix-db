//! Cypher division and remainder by zero, as in Neo4j: integer operands fail
//! with `arithmetic_error`, a float operand yields IEEE infinity or NaN,
//! which the response tags losslessly. A filter, a sort and an aggregate see
//! exactly the value a projection returns.

use super::{database, run};
use db::{cypher, HelixDB};
use serde_json::{json, Value};

const INF: &str = "Infinity";
const NEG_INF: &str = "-Infinity";
const NAN: &str = "NaN";

fn tagged(value: &str) -> Value {
    json!({"$type": "float", "value": value})
}

/// The first row's first column, or the error's category and detail.
async fn value(db: &HelixDB, query: &str) -> Value {
    match db.cypher(cypher::Request::new(query)).await {
        Ok(response) => response.rows[0][0].clone(),
        Err(cypher::Error::Query(error)) => json!([error.category, error.detail]),
        Err(error) => panic!("{query}: {error:?}"),
    }
}

/// Every operator over integer, float and mixed operands, by zero and by a
/// non-zero value, in a projection.
#[tokio::test]
async fn arithmetic_by_zero_follows_operand_types() {
    let db = database().await;
    let by_zero = json!(["arithmetic_error", "division_by_zero"]);
    for (expression, expected) in [
        // Integer operands.
        ("7 + 0", json!(7)),
        ("7 - 0", json!(7)),
        ("7 * 0", json!(0)),
        ("7 / 0", by_zero.clone()),
        ("7 % 0", by_zero.clone()),
        ("0 / 0", by_zero.clone()),
        ("0 % 0", by_zero.clone()),
        ("7 / 2", json!(3)),
        ("-7 / 2", json!(-3)),
        ("7 % -2", json!(1)),
        ("-7 % 2", json!(-1)),
        // Float operands.
        ("7.0 + 0.0", json!(7.0)),
        ("7.0 * 0.0", json!(0.0)),
        ("7.0 / 0.0", tagged(INF)),
        ("-7.0 / 0.0", tagged(NEG_INF)),
        ("0.0 / 0.0", tagged(NAN)),
        ("7.0 % 0.0", tagged(NAN)),
        ("7.0 / 2.0", json!(3.5)),
        ("7.5 % 2.0", json!(1.5)),
        // Mixed operands: the float decides.
        ("7 / 0.0", tagged(INF)),
        ("7.0 / 0", tagged(INF)),
        ("-7 / 0.0", tagged(NEG_INF)),
        ("0 / 0.0", tagged(NAN)),
        ("7 % 0.0", tagged(NAN)),
        ("7.0 % 0", tagged(NAN)),
        ("7 / 2.0", json!(3.5)),
        ("7.0 - 0", json!(7.0)),
        // Overflow is an error for integers and infinity for floats.
        (
            "9223372036854775807 + 1",
            json!(["arithmetic_error", "number_out_of_range"]),
        ),
        (
            "-9223372036854775808 / -1",
            json!(["arithmetic_error", "number_out_of_range"]),
        ),
        ("1.0e308 * 10", tagged(INF)),
    ] {
        assert_eq!(
            value(&db, &format!("RETURN {expression}")).await,
            expected,
            "{expression}"
        );
    }
    // A parameter divisor fails the same way when the expression is evaluated.
    run(&db, "CREATE (:D {iv: 7})").await;
    let error = db
        .cypher(
            serde_json::from_value(
                json!({"query": "MATCH (n:D) RETURN n.iv / $z", "parameters": {"z": 0}}),
            )
            .unwrap(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&error, cypher::Error::Query(error)
            if error.category == "arithmetic_error" && error.detail == "division_by_zero"),
        "{error:?}"
    );
    db.close().await.unwrap();
}

/// Over stored properties, a filter keeps exactly the rows whose projected
/// value satisfies it: `fv / 0 > 0` keeps the `Infinity` rows, never the
/// `NaN` one, and integer `iv / 0` fails in a projection and a filter alike.
#[tokio::test]
async fn filters_sorts_and_aggregates_agree_with_projected_values() {
    let db = database().await;
    run(
        &db,
        "UNWIND range(0, 9) AS i CREATE (:D {iv: i, fv: toFloat(i) - 3.0})",
    )
    .await;
    let by_zero = json!(["arithmetic_error", "division_by_zero"]);
    for query in [
        "MATCH (n:D) RETURN n.iv / 0",
        "MATCH (n:D) RETURN n.iv % 0",
        "MATCH (n:D) WHERE n.iv / 0 > 0 RETURN count(*)",
        "MATCH (n:D) WHERE n.iv % 0 = 0 RETURN count(*)",
        "MATCH (n:D) RETURN n.iv ORDER BY n.iv / 0",
        "MATCH (n:D) RETURN sum(n.iv / 0)",
        "MATCH (n:D) WITH n.iv / 0 AS q WHERE q > 0 RETURN count(*)",
    ] {
        assert_eq!(value(&db, query).await, by_zero, "{query}");
    }
    // fv runs -3.0..6.0, so fv / 0 is -Infinity three times, NaN once (0.0)
    // and Infinity six times.
    let projected = run(&db, "MATCH (n:D) RETURN n.fv / 0 AS q ORDER BY n.fv")
        .await
        .rows;
    let expected: Vec<Vec<Value>> = [NEG_INF, NEG_INF, NEG_INF, NAN, INF, INF, INF, INF, INF, INF]
        .into_iter()
        .map(|value| vec![tagged(value)])
        .collect();
    assert_eq!(projected, expected);
    for (predicate, count) in [
        ("n.fv / 0 > 0", 6),
        ("n.fv / 0 < 0", 3),
        ("n.fv / 0 >= 0", 6),
        ("n.fv / 0 <= 0", 3),
        ("n.fv / 0 = n.fv / 0", 9),
        ("n.fv / 0 = 1.0 / 0.0", 6),
        ("NOT (n.fv / 0 > 0)", 4),
        ("n.fv / 0 IS NULL", 0),
        ("n.fv % 0 > 0 OR n.fv % 0 <= 0", 0),
        ("n.iv / 2.0 > 2", 5),
    ] {
        assert_eq!(
            value(
                &db,
                &format!("MATCH (n:D) WHERE {predicate} RETURN count(*)")
            )
            .await,
            json!(count),
            "{predicate}"
        );
    }
    // Sorting places NaN after Infinity, ascending, and first descending.
    assert_eq!(
        run(&db, "MATCH (n:D) RETURN n.fv / 0 AS q ORDER BY q, n.fv")
            .await
            .rows,
        [NEG_INF, NEG_INF, NEG_INF, INF, INF, INF, INF, INF, INF, NAN]
            .into_iter()
            .map(|value| vec![tagged(value)])
            .collect::<Vec<_>>()
    );
    assert_eq!(
        run(
            &db,
            "MATCH (n:D) RETURN n.fv / 0 AS q ORDER BY q DESC, n.fv LIMIT 2"
        )
        .await
        .rows,
        vec![vec![tagged(NAN)], vec![tagged(INF)]]
    );
    // min and max share the sort order; sum and avg follow IEEE rules.
    for (aggregate, expected) in [
        ("min(n.fv / 0)", tagged(NEG_INF)),
        ("max(n.fv / 0)", tagged(NAN)),
        ("sum(n.fv / 0)", tagged(NAN)),
        ("avg(n.fv / 0)", tagged(NAN)),
        ("count(n.fv / 0)", json!(10)),
    ] {
        assert_eq!(
            value(&db, &format!("MATCH (n:D) RETURN {aggregate}")).await,
            expected,
            "{aggregate}"
        );
    }
    for (aggregate, expected) in [
        ("min(n.fv / 0)", tagged(INF)),
        ("max(n.fv / 0)", tagged(INF)),
        ("sum(n.fv / 0)", tagged(INF)),
        ("avg(n.fv / 0)", tagged(INF)),
        ("sum(n.fv / 0 + n.iv)", tagged(INF)),
    ] {
        assert_eq!(
            value(
                &db,
                &format!("MATCH (n:D) WHERE n.fv > 0 RETURN {aggregate}")
            )
            .await,
            expected,
            "{aggregate} over Infinity"
        );
    }
    for (aggregate, expected) in [
        ("min(n.fv / 0)", tagged(NAN)),
        ("max(n.fv / 0)", tagged(NAN)),
        ("sum(n.fv / 0)", tagged(NAN)),
        ("avg(n.fv / 0)", tagged(NAN)),
    ] {
        assert_eq!(
            value(
                &db,
                &format!("MATCH (n:D) WHERE n.fv = 0 RETURN {aggregate}")
            )
            .await,
            expected,
            "{aggregate} over NaN"
        );
    }
    // Infinity of each sign cancels to NaN; a finite total stays finite.
    assert_eq!(
        value(&db, "MATCH (n:D) WHERE n.fv <> 0 RETURN sum(n.fv / 0)").await,
        tagged(NAN)
    );
    assert_eq!(
        value(&db, "MATCH (n:D) WHERE n.fv <> 0 RETURN sum(n.fv / 2)").await,
        json!(7.5)
    );
    db.close().await.unwrap();
}
