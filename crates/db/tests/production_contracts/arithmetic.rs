//! Native arithmetic through public requests: a value that cannot be a JSON
//! number (infinity or NaN) is never produced, so a projection, a predicate
//! in a streamed or pulled region, and an aggregate agree on every row.

use db::{cypher, HelixDB, HelixDbSource};
use helix_ast::batch;
use helix_ast::error_code::QueryErrorCode;
use helix_ast::expr::{CompareOp, Expr, Predicate};
use helix_ast::projection::Projection;
use helix_ast::query::QueryRequest;
use helix_ast::traversal::{self, AggregateFunction};
use helix_ast::value::{PropertyInput, PropertyValue};

/// `Row` nodes with `iv` = 0..10 (integers) and `fv` = `iv` as a float.
async fn seed_rows(db: &HelixDB) {
    let mut write = batch::write_batch();
    for iv in 0..10_i64 {
        write = write.var_as(
            &format!("row{iv}"),
            traversal::g().add_n(
                "Row",
                vec![
                    ("iv", PropertyInput::from(iv)),
                    ("fv", PropertyInput::from(iv as f64)),
                ],
            ),
        );
    }
    db.query(QueryRequest::write(write.returning(Vec::<String>::new())))
        .await
        .expect("rows load");
}

/// The `out` variable, or the error's code and message.
async fn read<S: traversal::TraversalState>(
    db: &HelixDB,
    traversal: traversal::Traversal<S>,
) -> serde_json::Value {
    db.query(QueryRequest::read(
        batch::read_batch()
            .var_as("out", traversal)
            .returning(["out"]),
    ))
    .await
    .map(|mut response| response["out"].take())
    .unwrap_or_else(
        |error| serde_json::json!({ "error": error.error_code(), "message": error.to_string() }),
    )
}

fn rows() -> traversal::Traversal<traversal::OnNodes> {
    traversal::g().n_with_label("Row")
}

#[tokio::test]
async fn division_by_zero_fails_in_projections_predicates_and_windows() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "arithmetic-division".to_owned(),
    })
    .await
    .expect("fixture opens");
    seed_rows(&db).await;
    let zero_divisor = serde_json::json!({
        "error": QueryErrorCode::ArithmeticError,
        "message": "Query error: div expression has a zero divisor",
    });
    for (property, zero) in [
        ("iv", Expr::val(0_i64)),
        ("fv", Expr::val(0.0)),
        ("iv", Expr::val(0.0)),
        ("fv", Expr::val(0_i64)),
    ] {
        let divided = || Expr::prop(property).div_expr(zero.clone());
        let positive = || Predicate::compare(divided(), CompareOp::Gt, Expr::val(0_i64));
        for (shape, traversal) in [
            (
                "projection",
                rows().project(vec![Projection::expr("q", divided())]),
            ),
            ("streamed filter", rows().where_(positive()).id()),
            ("pulled filter", rows().where_(positive()).limit(5).id()),
            ("pulled count", rows().where_(positive()).limit(5).count()),
            ("count", rows().where_(positive()).count()),
            (
                "negated filter",
                rows().where_(Predicate::not(positive())).count(),
            ),
        ] {
            assert_eq!(
                read(&db, traversal).await,
                zero_divisor,
                "{property} / {zero:?} in {shape}"
            );
        }
    }
    // Remainder by zero fails the same way, as an integer operation.
    assert_eq!(
        read(
            &db,
            rows()
                .where_(Predicate::compare(
                    Expr::prop("iv").modulo(Expr::val(0_i64)),
                    CompareOp::Gte,
                    Expr::val(0_i64),
                ))
                .count(),
        )
        .await,
        serde_json::json!({
            "error": QueryErrorCode::ArithmeticError,
            "message": "Query error: mod expression has a zero divisor",
        })
    );
    // A row-dependent divisor fails only once a zero divisor is reached;
    // filtering it out first, or guarding with `case`, keeps every result
    // finite, and projection and predicate then agree row by row.
    let nonzero = || rows().where_(Predicate::neq("iv", 0_i64));
    assert_eq!(
        read(
            &db,
            nonzero()
                .order_by("iv", traversal::Order::Asc)
                .project(vec![Projection::expr(
                    "q",
                    Expr::val(6_i64).div_expr(Expr::prop("iv"))
                )])
        )
        .await,
        serde_json::json!([6.0, 3.0, 2.0, 1.5, 1.2, 1.0, 6.0 / 7.0, 0.75, 6.0 / 9.0]
            .map(|q| serde_json::json!({ "q": q })))
    );
    assert_eq!(
        read(
            &db,
            nonzero()
                .where_(Predicate::compare(
                    Expr::val(6_i64).div_expr(Expr::prop("iv")),
                    CompareOp::Gte,
                    Expr::val(2_i64),
                ))
                .count()
        )
        .await,
        serde_json::json!(3)
    );
    let guarded = Expr::case(
        vec![(Predicate::eq("iv", 0_i64), Expr::val(0.0))],
        Some(Expr::val(6_i64).div_expr(Expr::prop("iv"))),
    );
    assert_eq!(
        read(
            &db,
            rows()
                .where_(Predicate::lt("iv", 3_i64))
                .order_by("iv", traversal::Order::Asc)
                .project(vec![Projection::expr("q", guarded)])
        )
        .await,
        serde_json::json!([{ "q": 0.0 }, { "q": 6.0 }, { "q": 3.0 }])
    );
    assert_eq!(
        read(
            &db,
            rows().project(vec![Projection::expr(
                "q",
                Expr::val(6_i64).div_expr(Expr::prop("iv"))
            )])
        )
        .await,
        zero_divisor
    );
    db.close().await.expect("fixture closes");
}

/// `aggregateBy` fails rather than return infinity: a sum past the `f64`
/// range, or any function but `Count` over an infinity or NaN stored by
/// Cypher, so `Min` and `Max` cannot silently skip a NaN. A mean of finite
/// inputs is always finite, even when their sum is not, and finite results are
/// unchanged. Text that parses to a non-finite number
/// (`"NaN"`, `"inf"`, `"1e400"`) is not a numeric string, so it is skipped.
#[tokio::test]
async fn aggregates_fail_rather_than_return_non_finite_numbers() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "arithmetic-aggregates".to_owned(),
    })
    .await
    .expect("fixture opens");
    db.cypher(cypher::Request::new(
        "CREATE (:Big {v: 1.0e308}), (:Big {v: 1.0e308}), \
         (:Inf {v: 1.0 / 0.0}), (:Inf {v: 1.0}), \
         (:NaN {v: 0.0 / 0.0}), (:NaN {v: 5.0}), (:NaN {v: -3.0}), \
         (:Text {v: 'NaN'}), (:Text {v: 'inf'}), (:Text {v: '-Infinity'}), \
         (:Text {v: '1e400'}), (:Text {v: '1'}), (:Text {v: '2'})",
    ))
    .await
    .expect("cypher fixture loads");
    let aggregate = |label: &str, function| {
        traversal::g()
            .n_with_label(label)
            .aggregate_by(function, "v")
    };
    let failure = |function: AggregateFunction, reason: &str| {
        serde_json::json!({
            "error": QueryErrorCode::ArithmeticError,
            "message": format!("Query error: aggregateBy {function:?} {reason} is not a finite number"),
        })
    };
    let mut cases = vec![
        (
            "Big",
            AggregateFunction::Count,
            serde_json::json!([{ "v_Count": 2.0 }]),
        ),
        (
            "Big",
            AggregateFunction::Min,
            serde_json::json!([{ "v_Min": 1.0e308 }]),
        ),
        (
            "Big",
            AggregateFunction::Max,
            serde_json::json!([{ "v_Max": 1.0e308 }]),
        ),
        (
            "Big",
            AggregateFunction::Sum,
            failure(AggregateFunction::Sum, "result"),
        ),
        (
            "Big",
            AggregateFunction::Mean,
            serde_json::json!([{ "v_Mean": 1.0e308 }]),
        ),
        (
            "Inf",
            AggregateFunction::Count,
            serde_json::json!([{ "v_Count": 2.0 }]),
        ),
        (
            "NaN",
            AggregateFunction::Count,
            serde_json::json!([{ "v_Count": 3.0 }]),
        ),
        (
            "Text",
            AggregateFunction::Count,
            serde_json::json!([{ "v_Count": 2.0 }]),
        ),
        (
            "Text",
            AggregateFunction::Sum,
            serde_json::json!([{ "v_Sum": 3.0 }]),
        ),
        (
            "Text",
            AggregateFunction::Mean,
            serde_json::json!([{ "v_Mean": 1.5 }]),
        ),
        (
            "Text",
            AggregateFunction::Min,
            serde_json::json!([{ "v_Min": 1.0 }]),
        ),
        (
            "Text",
            AggregateFunction::Max,
            serde_json::json!([{ "v_Max": 2.0 }]),
        ),
    ];
    for label in ["Inf", "NaN"] {
        for function in [
            AggregateFunction::Sum,
            AggregateFunction::Mean,
            AggregateFunction::Min,
            AggregateFunction::Max,
        ] {
            cases.push((label, function, failure(function, "input")));
        }
    }
    for (label, function, expected) in cases {
        assert_eq!(
            read(&db, aggregate(label, function)).await,
            expected,
            "{label} {function:?}"
        );
    }
    db.close().await.expect("fixture closes");
}

/// Every arithmetic operation fails on a stored infinity or NaN, on either
/// side, in a projection and in a streamed or pulled filter, even where IEEE
/// 754 gives a finite result: `1 / inf` would be `0` and match `= 0`.
#[tokio::test]
async fn arithmetic_fails_on_stored_infinity_or_nan_on_either_side() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "arithmetic-non-finite-operands".to_owned(),
    })
    .await
    .expect("fixture opens");
    db.cypher(cypher::Request::new(
        "CREATE (:Inf {v: 1.0 / 0.0}), (:NegInf {v: -1.0 / 0.0}), (:NaN {v: 0.0 / 0.0})",
    ))
    .await
    .expect("cypher fixture loads");
    type Build = fn(Expr, Expr) -> Expr;
    let operations: [(&str, Build); 4] = [
        ("add", Expr::add_expr),
        ("sub", Expr::sub_expr),
        ("mul", Expr::mul_expr),
        ("div", Expr::div_expr),
    ];
    for label in ["Inf", "NegInf", "NaN"] {
        let nodes = || traversal::g().n_with_label(label);
        for (name, build) in operations {
            let failure = serde_json::json!({
                "error": QueryErrorCode::ArithmeticError,
                "message": format!("Query error: {name} expression operand is not a finite number"),
            });
            for (side, expression) in [
                ("left", build(Expr::prop("v"), Expr::val(2_i64))),
                ("right", build(Expr::val(1_i64), Expr::prop("v"))),
                ("right float", build(Expr::val(0.5), Expr::prop("v"))),
                ("both", build(Expr::prop("v"), Expr::prop("v"))),
            ] {
                let zero =
                    || Predicate::compare(expression.clone(), CompareOp::Eq, Expr::val(0_i64));
                for (shape, traversal) in [
                    (
                        "projection",
                        nodes().project(vec![Projection::expr("q", expression.clone())]),
                    ),
                    ("streamed filter", nodes().where_(zero()).count()),
                    ("pulled filter", nodes().where_(zero()).limit(1).id()),
                ] {
                    assert_eq!(
                        read(&db, traversal).await,
                        failure,
                        "{label} {name} {side} in {shape}"
                    );
                }
            }
        }
        assert_eq!(
            read(
                &db,
                nodes().project(vec![Projection::expr("q", Expr::prop("v").neg_expr())])
            )
            .await,
            serde_json::json!({
                "error": QueryErrorCode::ArithmeticError,
                "message": "Query error: neg expression operand is not a finite number",
            }),
            "{label} neg"
        );
    }
    db.close().await.expect("fixture closes");
}

/// `sackAdd` is native addition too: an `i64` overflow, a sum past the `f64`
/// range, or a stored infinity or NaN fails with `arithmetic_error`, whether
/// the sack was set first or the value starts it, while a finite sum is
/// unchanged.
#[tokio::test]
async fn sack_addition_fails_rather_than_return_non_finite_numbers() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "arithmetic-sack".to_owned(),
    })
    .await
    .expect("fixture opens");
    db.cypher(cypher::Request::new(
        "CREATE (:Big {v: 1.0e308, iv: 9223372036854775807}), (:Inf {v: 1.0 / 0.0}), \
         (:Small {v: 2.5, iv: 4})",
    ))
    .await
    .expect("cypher fixture loads");
    let failure = |message: &str| {
        serde_json::json!({
            "error": QueryErrorCode::ArithmeticError,
            "message": format!("Query error: {message}"),
        })
    };
    let sack = |label: &str, initial: PropertyValue, property: &str| {
        traversal::g()
            .n_with_label(label)
            .with_sack(initial)
            .sack_add(property)
            .sack_get()
    };
    for (label, initial, property, expected) in [
        (
            "Big",
            PropertyValue::from(1.0e308),
            "v",
            failure("sack_add result is not a finite number"),
        ),
        (
            "Big",
            PropertyValue::from(1_i64),
            "iv",
            failure("sack_add overflows i64"),
        ),
        (
            "Inf",
            PropertyValue::from(1_i64),
            "v",
            failure("sack_add operand is not a finite number"),
        ),
    ] {
        assert_eq!(
            read(&db, sack(label, initial, property)).await,
            expected,
            "{label}.{property}"
        );
    }
    // Without `withSack`, the value starts the sack and is checked the same.
    let unset = |label: &str, property: &str| {
        traversal::g()
            .n_with_label(label)
            .sack_add(property)
            .sack_get()
    };
    assert_eq!(
        read(&db, unset("Inf", "v")).await,
        failure("sack_add operand is not a finite number")
    );
    assert_eq!(
        read(&db, unset("Small", "v")).await[0]["sack"],
        serde_json::json!(2.5)
    );
    for (initial, property, expected) in [
        (PropertyValue::from(1.0), "v", serde_json::json!(3.5)),
        (PropertyValue::from(1_i64), "iv", serde_json::json!(5)),
    ] {
        assert_eq!(
            read(&db, sack("Small", initial, property)).await[0]["sack"],
            expected,
            "Small.{property}"
        );
    }
    db.close().await.expect("fixture closes");
}

/// A property written from an expression follows the same contract: `addN`
/// or `setProperty` with a zero divisor or an out-of-range result fails with
/// `arithmetic_error` and writes nothing, instead of storing infinity.
#[tokio::test]
async fn expression_property_writes_fail_rather_than_store_non_finite_numbers() {
    let db = HelixDB::open(HelixDbSource::InMemory {
        database: "arithmetic-writes".to_owned(),
    })
    .await
    .expect("fixture opens");
    seed_rows(&db).await;
    let write = |traversal: traversal::Traversal<traversal::OnNodes, traversal::WriteEnabled>| {
        db.query(QueryRequest::write(
            batch::write_batch()
                .var_as("out", traversal)
                .returning(["out"]),
        ))
    };
    let error = write(traversal::g().add_n(
        "W",
        vec![(
            "v",
            PropertyInput::Expr(Expr::val(1_i64).div_expr(Expr::val(0_i64))),
        )],
    ))
    .await
    .expect_err("a zero divisor fails the write");
    assert_eq!(error.error_code(), QueryErrorCode::ArithmeticError);
    assert_eq!(
        error.to_string(),
        "Query error: div expression has a zero divisor"
    );
    assert_eq!(
        read(&db, traversal::g().n_with_label("W").count()).await,
        serde_json::json!(0)
    );
    let error = write(rows().set_property(
        "scaled",
        PropertyInput::Expr(Expr::prop("fv").mul_expr(Expr::val(f64::MAX))),
    ))
    .await
    .expect_err("an out-of-range result fails the write");
    assert_eq!(error.error_code(), QueryErrorCode::ArithmeticError);
    assert_eq!(
        error.to_string(),
        "Query error: mul expression result is not a finite number"
    );
    assert_eq!(
        read(&db, rows().where_(Predicate::is_not_null("scaled")).count()).await,
        serde_json::json!(0)
    );
    // A finite expression still writes its value.
    write(rows().set_property(
        "scaled",
        PropertyInput::Expr(Expr::prop("iv").div_expr(Expr::val(4_i64))),
    ))
    .await
    .expect("a finite expression writes");
    assert_eq!(
        read(
            &db,
            rows()
                .where_(Predicate::eq("iv", 2_i64))
                .values(vec!["scaled"])
        )
        .await,
        serde_json::json!([{ "scaled": 0.5 }])
    );
    db.close().await.expect("fixture closes");
}
