use super::*;
use crate::error::{
    DivisionOperation, EvaluationError, EvaluationOperand, FloatOperation, IntegerOperation,
};
use helix_ast::error_code::QueryErrorCode;
use helix_planner::ir::native::Arithmetic;

#[tokio::test]
async fn resolved_native_semantics_preserve_values_laziness_and_checked_boundaries() {
    let db = test_support::open_db("native-scalar-domain").await;
    let ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let row = current_node(u64::MAX);
    assert_eq!(
        ctx.eval_expr(&row, &Expr::Id).await.unwrap(),
        DbPropertyValue::I64(i64::MAX)
    );
    for value in [
        PropertyValue::Null,
        PropertyValue::DateTime(17),
        PropertyValue::Bytes(vec![0, 255]),
        PropertyValue::F32(0.5),
        PropertyValue::F32Array(vec![1.0, 2.0]),
        PropertyValue::F64Array(vec![1.5]),
        PropertyValue::I64Array(vec![i64::MIN, i64::MAX]),
        PropertyValue::StringArray(vec!["x".into()]),
        PropertyValue::Object(std::collections::BTreeMap::from([(
            "value".into(),
            PropertyValue::Null,
        )])),
    ] {
        assert_eq!(
            ctx.eval_expr(&row, &Expr::Constant(value.clone()))
                .await
                .unwrap(),
            super::super::super::values::ast_to_db_value(value)
        );
    }
    let missing = Expr::param("missing");
    let short_circuit = Predicate::or(vec![
        Predicate::Compare {
            left: Expr::val(PropertyValue::Null),
            op: CompareOp::Eq,
            right: Expr::val(PropertyValue::Null),
        },
        Predicate::Compare {
            left: missing.clone(),
            op: CompareOp::Eq,
            right: Expr::val(1),
        },
    ]);
    assert!(ctx.eval_predicate(&row, &short_circuit).await.unwrap());
    assert!(!ctx
        .eval_predicate(
            &row,
            &Predicate::Between {
                value: Expr::val(0),
                min: Expr::val(1),
                max: missing.clone()
            }
        )
        .await
        .unwrap());
    for (expression, expected) in [
        (
            Expr::val(1).modulo(Expr::val(0)),
            EvaluationError::ZeroDivisor {
                operation: DivisionOperation::Remainder,
            },
        ),
        (
            Expr::val(i64::MIN).modulo(Expr::val(-1)),
            EvaluationError::IntegerOverflow {
                operation: IntegerOperation::Remainder,
            },
        ),
        (
            Expr::val(i64::MIN).neg_expr(),
            EvaluationError::IntegerOverflow {
                operation: IntegerOperation::Negation,
            },
        ),
    ] {
        assert!(matches!(
            ctx.eval_expr(&row, &expression).await,
            Err(HelixDbError::Evaluation(actual)) if actual == expected
        ));
    }
    assert!(ctx
        .eval_expr(&row, &Expr::val("bad").modulo(missing))
        .await
        .unwrap_err()
        .to_string()
        .contains("mod left expression must be i64"));
    db.close().await.unwrap();
}

#[tokio::test]
async fn expressions_cover_arithmetic_case_parameters_and_errors() {
    let db = test_support::open_db("stream-eval-expressions").await;
    let id =
        test_support::add_node_with_properties(&db, "User", vec![("age", PropertyValue::I64(37))])
            .await;
    let ctx = ExecutionContext::new(
        &db,
        context::ParamBindings::default().with_value(name("bonus"), PropertyValue::I64(5)),
    );
    let row = current_node(id);

    assert_eq!(
        ctx.eval_expr(&row, &Expr::prop("missing")).await.unwrap(),
        DbPropertyValue::Null
    );
    assert_eq!(
        ctx.eval_expr(&row, &Expr::id()).await.unwrap(),
        DbPropertyValue::I64(id as i64)
    );
    assert_eq!(
        ctx.eval_expr(&row, &Expr::param("bonus")).await.unwrap(),
        DbPropertyValue::I64(5)
    );
    assert_eq!(
        ctx.eval_expr(&row, &Expr::val(8).add_expr(Expr::param("bonus")))
            .await
            .unwrap(),
        DbPropertyValue::F64(13.0)
    );
    assert_eq!(
        ctx.eval_expr(&row, &Expr::val(8).sub_expr(Expr::val(3)))
            .await
            .unwrap(),
        DbPropertyValue::F64(5.0)
    );
    assert_eq!(
        ctx.eval_expr(&row, &Expr::val(6).mul_expr(Expr::val(7)))
            .await
            .unwrap(),
        DbPropertyValue::F64(42.0)
    );
    assert_eq!(
        ctx.eval_expr(&row, &Expr::val(9).div_expr(Expr::val(3)))
            .await
            .unwrap(),
        DbPropertyValue::F64(3.0)
    );
    assert_eq!(
        ctx.eval_expr(&row, &Expr::val(9).modulo(Expr::val(4)))
            .await
            .unwrap(),
        DbPropertyValue::I64(1)
    );
    assert_eq!(
        ctx.eval_expr(&row, &Expr::val(4).neg_expr()).await.unwrap(),
        DbPropertyValue::I64(-4)
    );
    assert_eq!(
        ctx.eval_expr(&row, &Expr::val(2.5).neg_expr())
            .await
            .unwrap(),
        DbPropertyValue::F64(-2.5)
    );
    assert_eq!(
        ctx.eval_expr(
            &row,
            &Expr::case(
                vec![(
                    Predicate::Gt {
                        left: Expr::prop("age"),
                        right: Expr::val(30),
                    },
                    Expr::val("senior"),
                )],
                Some(Expr::val("junior")),
            ),
        )
        .await
        .unwrap(),
        DbPropertyValue::String("senior".to_string())
    );
    assert_eq!(
        ctx.eval_expr(&row, &Expr::case(Vec::new(), None))
            .await
            .unwrap(),
        DbPropertyValue::Null
    );

    assert!(ctx
        .eval_expr(&ExecutionRow::empty(), &Expr::id())
        .await
        .unwrap_err()
        .to_string()
        .contains("id expression has no current element"));
    assert!(ctx
        .eval_expr(&row, &Expr::val("nope").add_expr(Expr::val(1)))
        .await
        .unwrap_err()
        .to_string()
        .contains("left expression must be numeric"));
    assert!(ctx
        .eval_expr(&row, &Expr::val("nope").neg_expr())
        .await
        .unwrap_err()
        .to_string()
        .contains("neg expression must be numeric"));
    // A CASE condition without operands is rejected with the planner's message.
    for (predicate, message) in [
        (
            Predicate::and(Vec::new()),
            "and predicate must contain at least one child",
        ),
        (
            Predicate::or(Vec::new()),
            "or predicate must contain at least one child",
        ),
    ] {
        assert!(matches!(
            ctx.eval_expr(&row, &Expr::case(vec![(predicate, Expr::val(1))], None))
                .await,
            Err(HelixDbError::Query(error)) if error == message
        ));
    }
}

#[tokio::test]
async fn expressions_cover_datetime_else_branch_and_type_error_edges() {
    let db = test_support::open_db("stream-eval-expression-edges").await;
    let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let row = ExecutionRow::empty();

    // The clock is the request's statement time, read once, never the wall
    // clock at each evaluation.
    ctx.statement_time = 1_000_000_000_000;
    assert_eq!(
        ctx.eval_expr(&row, &Expr::Timestamp).await.unwrap(),
        DbPropertyValue::I64(1_000_000_000_000)
    );
    assert_eq!(
        ctx.eval_expr(&row, &Expr::DateTimeNow).await.unwrap(),
        DbPropertyValue::DateTime(1_000_000_000_000)
    );
    assert_eq!(
        ctx.eval_expr(
            &row,
            &Expr::case(
                vec![(
                    Predicate::Eq {
                        left: Expr::val(1),
                        right: Expr::val(2),
                    },
                    Expr::val("then"),
                )],
                Some(Expr::val("else")),
            ),
        )
        .await
        .unwrap(),
        DbPropertyValue::String("else".to_string())
    );

    assert!(ctx
        .eval_expr(&row, &Expr::Property(String::new()))
        .await
        .unwrap_err()
        .to_string()
        .contains("expression property name must not be empty"));
    assert!(ctx
        .eval_expr(&row, &Expr::Param(String::new()))
        .await
        .unwrap_err()
        .to_string()
        .contains("expression parameter name must not be empty"));
    assert!(ctx
        .eval_expr(&row, &Expr::val(1).add_expr(Expr::val("nope")))
        .await
        .unwrap_err()
        .to_string()
        .contains("right expression must be numeric"));
    assert!(ctx
        .eval_expr(&row, &Expr::val("nope").modulo(Expr::val(1)))
        .await
        .unwrap_err()
        .to_string()
        .contains("mod left expression must be i64"));
    assert!(ctx
        .eval_expr(&row, &Expr::val(1).modulo(Expr::val("nope")))
        .await
        .unwrap_err()
        .to_string()
        .contains("mod right expression must be i64"));

    for expression in [
        Expr::param("missing").modulo(Expr::val(1)),
        Expr::val(1).modulo(Expr::param("missing")),
        Expr::case(
            vec![(
                Predicate::Eq {
                    left: Expr::param("missing"),
                    right: Expr::val(1),
                },
                Expr::val("then"),
            )],
            Some(Expr::val("else")),
        ),
    ] {
        assert_eq!(
            ctx.eval_expr(&row, &expression)
                .await
                .expect_err("nested missing parameters are propagated")
                .to_string(),
            "Query error: parameter `missing` is not bound"
        );
    }
}

/// Every operand type failure reports the operand, the value's type and
/// `type_error`; every failed integer operation reports `arithmetic_error`.
/// Both are the caller's (HTTP 400), never internal failures.
#[tokio::test]
async fn runtime_operand_failures_are_typed_client_errors() {
    let db = test_support::open_db("stream-eval-operand-failures").await;
    let id = test_support::add_node_with_properties(
        &db,
        "Poison",
        vec![("iv", PropertyValue::String("bad".into()))],
    )
    .await;
    let ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let row = current_node(id);
    let non_numeric = [
        (PropertyValue::Null, "Null"),
        (PropertyValue::Bool(true), "Bool"),
        (PropertyValue::DateTime(17), "DateTime"),
        (PropertyValue::String("7".into()), "String"),
        (PropertyValue::Bytes(vec![7]), "Bytes"),
        (PropertyValue::I64Array(vec![7]), "I64Array"),
        (PropertyValue::F64Array(vec![7.0]), "F64Array"),
        (PropertyValue::F32Array(vec![7.0]), "F32Array"),
        (PropertyValue::StringArray(vec!["7".into()]), "StringArray"),
        (PropertyValue::Array(vec![PropertyValue::I64(7)]), "Array"),
        (
            PropertyValue::Object(std::collections::BTreeMap::new()),
            "Object",
        ),
    ];
    let arithmetic: [fn(Expr, Expr) -> Expr; 4] = [
        Expr::add_expr,
        Expr::sub_expr,
        Expr::mul_expr,
        Expr::div_expr,
    ];
    let mut cases = Vec::new();
    for (value, found) in non_numeric.iter().cloned() {
        let bad = || Expr::Constant(value.clone());
        for operator in arithmetic {
            cases.push((
                operator(bad(), Expr::val(1)),
                EvaluationOperand::ArithmeticLeft,
                found,
            ));
            cases.push((
                operator(Expr::val(1), bad()),
                EvaluationOperand::ArithmeticRight,
                found,
            ));
        }
        cases.push((bad().neg_expr(), EvaluationOperand::Negation, found));
        cases.push((
            bad().modulo(Expr::val(1)),
            EvaluationOperand::RemainderLeft,
            found,
        ));
        cases.push((
            Expr::val(1).modulo(bad()),
            EvaluationOperand::RemainderRight,
            found,
        ));
    }
    // A stored string or a missing property (read as Null) fails the same
    // way; `modulo` also refuses floats, including `+ - * /` results.
    cases.extend([
        (
            Expr::prop("iv").add_expr(Expr::val(1)),
            EvaluationOperand::ArithmeticLeft,
            "String",
        ),
        (
            Expr::prop("absent").add_expr(Expr::val(1)),
            EvaluationOperand::ArithmeticLeft,
            "Null",
        ),
        (
            Expr::val(1.5).modulo(Expr::val(1)),
            EvaluationOperand::RemainderLeft,
            "F64",
        ),
        (
            Expr::val(7).modulo(Expr::val(7).sub_expr(Expr::val(1))),
            EvaluationOperand::RemainderRight,
            "F64",
        ),
    ]);
    for (expression, operand, found) in cases {
        let error = ctx.eval_expr(&row, &expression).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            format!(
                "Query error: {operand} must be {}, got {found}",
                operand.expected()
            )
        );
        assert!(
            matches!(
                error,
                HelixDbError::Evaluation(EvaluationError::OperandType {
                    operand: actual_operand,
                    found: actual_found,
                }) if actual_operand == operand && actual_found == found
            ),
            "{expression:?}"
        );
        assert_eq!(error.error_code(), QueryErrorCode::TypeError);
    }
    for expression in [
        Expr::val(1).modulo(Expr::val(0)),
        Expr::val(i64::MIN).modulo(Expr::val(-1)),
        Expr::val(i64::MIN).neg_expr(),
        Expr::val(1).div_expr(Expr::val(0)),
        Expr::val(f64::MAX).mul_expr(Expr::val(2)),
    ] {
        assert_eq!(
            ctx.eval_expr(&row, &expression)
                .await
                .unwrap_err()
                .error_code(),
            QueryErrorCode::ArithmeticError
        );
    }
    db.close().await.unwrap();
}

/// Native arithmetic never yields infinity or NaN: a zero divisor or an
/// out-of-range result fails, for integer, float and mixed operands, in a
/// projection and in a predicate alike. A non-zero divisor and every other
/// operation by zero return the ordinary finite result.
#[tokio::test]
async fn native_arithmetic_is_finite_or_fails() {
    let db = test_support::open_db("stream-eval-finite-arithmetic").await;
    let ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let row = ExecutionRow::empty();
    let division_by_zero = EvaluationError::ZeroDivisor {
        operation: DivisionOperation::Division,
    };
    type Build = fn(Expr, Expr) -> Expr;
    let operations: [(&str, Build); 4] = [
        ("add", Expr::add_expr),
        ("sub", Expr::sub_expr),
        ("mul", Expr::mul_expr),
        ("div", Expr::div_expr),
    ];
    // (left, right, label) for integer, float and mixed operands.
    let operands = |zero: bool| -> [(PropertyValue, PropertyValue, &str); 4] {
        if zero {
            [
                (PropertyValue::I64(6), PropertyValue::I64(0), "int/int"),
                (
                    PropertyValue::F64(6.0),
                    PropertyValue::F64(0.0),
                    "float/float",
                ),
                (PropertyValue::I64(6), PropertyValue::F64(-0.0), "int/float"),
                (PropertyValue::F64(6.0), PropertyValue::I64(0), "float/int"),
            ]
        } else {
            [
                (PropertyValue::I64(6), PropertyValue::I64(4), "int/int"),
                (
                    PropertyValue::F64(6.0),
                    PropertyValue::F64(4.0),
                    "float/float",
                ),
                (PropertyValue::I64(6), PropertyValue::F64(4.0), "int/float"),
                (PropertyValue::F64(6.0), PropertyValue::I64(4), "float/int"),
            ]
        }
    };
    for (name, build) in operations {
        for (left, right, kinds) in operands(false) {
            let expected = match name {
                "add" => 10.0,
                "sub" => 2.0,
                "mul" => 24.0,
                _ => 1.5,
            };
            assert_eq!(
                ctx.eval_expr(&row, &build(Expr::val(left), Expr::val(right)))
                    .await
                    .unwrap(),
                DbPropertyValue::F64(expected),
                "{name} {kinds}"
            );
        }
        for (left, right, kinds) in operands(true) {
            let expression = build(Expr::val(left), Expr::val(right));
            let result = ctx.eval_expr(&row, &expression).await;
            if name == "div" {
                assert!(
                    matches!(&result, Err(HelixDbError::Evaluation(error))
                        if *error == division_by_zero),
                    "{name} {kinds}: {result:?}"
                );
                // A predicate fails the same way instead of seeing infinity.
                let predicate = Predicate::Compare {
                    left: expression,
                    op: CompareOp::Gt,
                    right: Expr::val(0),
                };
                assert!(
                    matches!(ctx.eval_predicate(&row, &predicate).await,
                        Err(HelixDbError::Evaluation(error)) if error == division_by_zero),
                    "{name} {kinds} predicate"
                );
            } else {
                let expected = match name {
                    "add" | "sub" => 6.0,
                    _ => 0.0,
                };
                assert_eq!(
                    result.unwrap(),
                    DbPropertyValue::F64(expected),
                    "{name} {kinds}"
                );
            }
        }
    }
    // 0 / 0 would be NaN; it fails as a zero divisor too.
    for (left, right) in [
        (PropertyValue::I64(0), PropertyValue::I64(0)),
        (PropertyValue::F64(0.0), PropertyValue::F64(0.0)),
    ] {
        assert!(matches!(
            ctx.eval_expr(&row, &Expr::val(left).div_expr(Expr::val(right))).await,
            Err(HelixDbError::Evaluation(error)) if error == division_by_zero
        ));
    }
    // Overflow past the f64 range, and a non-finite operand, also fail.
    for (expression, message) in [
        (
            Expr::val(f64::MAX).add_expr(Expr::val(f64::MAX)),
            "add expression result is not a finite number",
        ),
        (
            Expr::val(-f64::MAX).sub_expr(Expr::val(f64::MAX)),
            "sub expression result is not a finite number",
        ),
        (
            Expr::val(f64::MAX).mul_expr(Expr::val(2)),
            "mul expression result is not a finite number",
        ),
        (
            Expr::val(f64::MAX).div_expr(Expr::val(0.5)),
            "div expression result is not a finite number",
        ),
        (
            Expr::val(f64::NAN).add_expr(Expr::val(1)),
            "add expression operand is not a finite number",
        ),
        (
            Expr::val(f64::INFINITY).mul_expr(Expr::val(0)),
            "mul expression operand is not a finite number",
        ),
        (
            Expr::val(1).div_expr(Expr::val(f64::INFINITY)),
            "div expression operand is not a finite number",
        ),
        (
            Expr::val(f64::INFINITY).div_expr(Expr::val(0)),
            "div expression operand is not a finite number",
        ),
        (
            Expr::val(f64::INFINITY).neg_expr(),
            "neg expression operand is not a finite number",
        ),
        (
            Expr::val(f64::NAN).neg_expr(),
            "neg expression operand is not a finite number",
        ),
        (
            Expr::val(7).modulo(Expr::val(0)),
            "mod expression has a zero divisor",
        ),
        (
            Expr::val(0).modulo(Expr::val(0)),
            "mod expression has a zero divisor",
        ),
        (
            Expr::val(i64::MIN).modulo(Expr::val(-1)),
            "mod expression overflows i64",
        ),
        (
            Expr::val(7.0).modulo(Expr::val(2)),
            "mod left expression must be i64, got F64",
        ),
        (
            Expr::val(7).modulo(Expr::val(0.0)),
            "mod right expression must be i64, got F64",
        ),
    ] {
        let error = ctx.eval_expr(&row, &expression).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("Query error: {message}"),
            "{expression:?}"
        );
        let code = if message.contains("must be i64") {
            QueryErrorCode::TypeError
        } else {
            QueryErrorCode::ArithmeticError
        };
        assert_eq!(error.error_code(), code, "{expression:?}");
    }
    // Finite results at the edges of the range still pass.
    for (expression, expected) in [
        (Expr::val(f64::MAX).add_expr(Expr::val(0)), f64::MAX),
        (
            Expr::val(f64::MIN_POSITIVE).div_expr(Expr::val(2.0)),
            f64::MIN_POSITIVE / 2.0,
        ),
        (Expr::val(0).div_expr(Expr::val(5)), 0.0),
        (Expr::val(0.0).neg_expr(), -0.0),
        (
            Expr::val(i64::MAX).mul_expr(Expr::val(i64::MAX)),
            (i64::MAX as f64).powi(2),
        ),
    ] {
        assert_eq!(
            ctx.eval_expr(&row, &expression).await.unwrap(),
            DbPropertyValue::F64(expected),
            "{expression:?}"
        );
    }
    for (left, right, expected) in [(7, 3, 1), (-7, 3, -1), (7, -3, 1), (0, 5, 0)] {
        assert_eq!(
            ctx.eval_expr(&row, &Expr::val(left).modulo(Expr::val(right)))
                .await
                .unwrap(),
            DbPropertyValue::I64(expected)
        );
    }
    db.close().await.unwrap();
}

/// A stored infinity or NaN fails every arithmetic operation on either side,
/// in a projection and in a predicate, even where IEEE 754 gives a finite
/// result (`1 / inf` is `0`, `inf * 0` is NaN). A finite operand beside it
/// never matters.
#[tokio::test]
async fn non_finite_operands_fail_every_operation_on_either_side() {
    let db = test_support::open_db("stream-eval-non-finite-operands").await;
    let ctx = ExecutionContext::new(&db, context::ParamBindings::default());
    let row = ExecutionRow::empty();
    type Build = fn(Expr, Expr) -> Expr;
    let operations: [(Arithmetic, Build); 4] = [
        (Arithmetic::Add, Expr::add_expr),
        (Arithmetic::Subtract, Expr::sub_expr),
        (Arithmetic::Multiply, Expr::mul_expr),
        (Arithmetic::Divide, Expr::div_expr),
    ];
    for (operation, build) in operations {
        let expected = EvaluationError::NonFiniteOperand {
            operation: FloatOperation::Arithmetic(operation),
        };
        for non_finite in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            for finite in [
                PropertyValue::I64(0),
                PropertyValue::I64(2),
                PropertyValue::F64(-0.5),
                PropertyValue::F64(f64::MAX),
            ] {
                for (side, expression) in [
                    (
                        "left",
                        build(Expr::val(non_finite), Expr::val(finite.clone())),
                    ),
                    (
                        "right",
                        build(Expr::val(finite.clone()), Expr::val(non_finite)),
                    ),
                    ("both", build(Expr::val(non_finite), Expr::val(non_finite))),
                ] {
                    let label = format!("{} {side} {non_finite} {finite:?}", operation.name());
                    assert!(
                        matches!(ctx.eval_expr(&row, &expression).await,
                            Err(HelixDbError::Evaluation(error)) if error == expected),
                        "{label}"
                    );
                    let predicate = Predicate::Compare {
                        left: expression,
                        op: CompareOp::Eq,
                        right: Expr::val(0),
                    };
                    assert!(
                        matches!(ctx.eval_predicate(&row, &predicate).await,
                            Err(HelixDbError::Evaluation(error)) if error == expected),
                        "{label} predicate"
                    );
                }
            }
        }
    }
    for non_finite in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
        assert!(matches!(
            ctx.eval_expr(&row, &Expr::val(non_finite).neg_expr()).await,
            Err(HelixDbError::Evaluation(EvaluationError::NonFiniteNegation))
        ));
    }
    db.close().await.unwrap();
}
