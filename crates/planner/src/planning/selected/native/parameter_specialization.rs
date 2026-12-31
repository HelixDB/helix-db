//! Immutable request-parameter specialization for predicate planning.

use helix_ast::expr::{Expr, Predicate, WhenThen};
use helix_ast::grep::GrepPattern;
use helix_ast::value::{PropertyInput, PropertyValue};

use crate::{context, error, ir};

enum PlanningParameter {
    Literal(PropertyValue),
    Runtime(ir::NonEmptyString),
}

pub(super) fn predicate(
    ctx: &context::PlannerContext,
    predicate: &Predicate,
) -> Result<Predicate, error::PlannerError> {
    Ok(match predicate {
        Predicate::Eq { left, right } => Predicate::Eq {
            left: expression(ctx, left)?,
            right: expression(ctx, right)?,
        },
        Predicate::Neq { left, right } => Predicate::Neq {
            left: expression(ctx, left)?,
            right: expression(ctx, right)?,
        },
        Predicate::Gt { left, right } => Predicate::Gt {
            left: expression(ctx, left)?,
            right: expression(ctx, right)?,
        },
        Predicate::Gte { left, right } => Predicate::Gte {
            left: expression(ctx, left)?,
            right: expression(ctx, right)?,
        },
        Predicate::Lt { left, right } => Predicate::Lt {
            left: expression(ctx, left)?,
            right: expression(ctx, right)?,
        },
        Predicate::Lte { left, right } => Predicate::Lte {
            left: expression(ctx, left)?,
            right: expression(ctx, right)?,
        },
        Predicate::Between { value, min, max } => Predicate::Between {
            value: expression(ctx, value)?,
            min: expression(ctx, min)?,
            max: expression(ctx, max)?,
        },
        Predicate::HasKey { .. } | Predicate::IsNull { .. } | Predicate::IsNotNull { .. } => {
            predicate.clone()
        }
        Predicate::StartsWith { value, prefix } => Predicate::StartsWith {
            value: expression(ctx, value)?,
            prefix: expression(ctx, prefix)?,
        },
        Predicate::EndsWith { value, suffix } => Predicate::EndsWith {
            value: expression(ctx, value)?,
            suffix: expression(ctx, suffix)?,
        },
        Predicate::Contains { value, substring } => Predicate::Contains {
            value: expression(ctx, value)?,
            substring: expression(ctx, substring)?,
        },
        Predicate::IsIn { value, values } => Predicate::IsIn {
            value: expression(ctx, value)?,
            values: expression(ctx, values)?,
        },
        Predicate::Matches { value, pattern } => Predicate::Matches {
            value: expression(ctx, value)?,
            pattern: grep_pattern(ctx, pattern)?,
        },
        Predicate::And { predicates } => Predicate::And {
            predicates: predicates
                .iter()
                .map(|child| self::predicate(ctx, child))
                .collect::<Result<_, _>>()?,
        },
        Predicate::Or { predicates } => Predicate::Or {
            predicates: predicates
                .iter()
                .map(|child| self::predicate(ctx, child))
                .collect::<Result<_, _>>()?,
        },
        Predicate::Not { predicate } => Predicate::Not {
            predicate: Box::new(self::predicate(ctx, predicate)?),
        },
        Predicate::Compare { left, op, right } => Predicate::Compare {
            left: expression(ctx, left)?,
            op: *op,
            right: expression(ctx, right)?,
        },
    })
}

/// Specialize a grep pattern's text. A bound pattern parameter becomes
/// literal text, which the caller's plan constructor (`PredicatePlan::new` or
/// `GrepPlan::new`) checks with the grep matcher, so an invalid bound pattern
/// fails planning whatever rows the request reads. Only a parameter that is
/// unbound or late bound (a `for_each` body) stays an expression, checked when
/// it is evaluated.
pub(super) fn grep_pattern(
    ctx: &context::PlannerContext,
    pattern: &GrepPattern,
) -> Result<GrepPattern, error::PlannerError> {
    let text = |text: &PropertyInput| -> Result<PropertyInput, error::PlannerError> {
        Ok(match text {
            PropertyInput::Value(_) => text.clone(),
            PropertyInput::Expr(text) => PropertyInput::Expr(expression(ctx, text)?),
        })
    };
    Ok(match pattern {
        GrepPattern::Literal {
            text: pattern,
            case_insensitive,
        } => GrepPattern::Literal {
            text: text(pattern)?,
            case_insensitive: *case_insensitive,
        },
        GrepPattern::Regex {
            text: pattern,
            case_insensitive,
        } => GrepPattern::Regex {
            text: text(pattern)?,
            case_insensitive: *case_insensitive,
        },
    })
}

pub(super) fn search_tenant_value(
    ctx: &context::PlannerContext,
    tenant_value: Option<&PropertyInput>,
) -> Result<Option<PropertyInput>, error::PlannerError> {
    let Some(tenant_value) = tenant_value else {
        return Ok(None);
    };
    match tenant_value {
        PropertyInput::Value(value) => Ok(Some(PropertyInput::Value(value.clone()))),
        PropertyInput::Expr(expr) => {
            let specialized = expression(ctx, expr)?;
            if matches!(specialized, Expr::Constant(PropertyValue::Null))
                && !matches!(expr, Expr::Constant(_))
            {
                return Ok(Some(PropertyInput::Expr(expr.clone())));
            }
            Ok(Some(PropertyInput::Expr(specialized)))
        }
    }
}

fn expression(
    ctx: &context::PlannerContext,
    expression: &Expr,
) -> Result<Expr, error::PlannerError> {
    Ok(match expression {
        Expr::Property(_) | Expr::Id | Expr::Timestamp | Expr::DateTimeNow | Expr::Constant(_) => {
            expression.clone()
        }
        Expr::Param(name) => match planning_parameter(ctx, name)? {
            PlanningParameter::Literal(value) => Expr::Constant(value),
            PlanningParameter::Runtime(name) => Expr::Param(name.as_ref().to_owned()),
        },
        Expr::Add { left, right } => Expr::Add {
            left: Box::new(self::expression(ctx, left)?),
            right: Box::new(self::expression(ctx, right)?),
        },
        Expr::Sub { left, right } => Expr::Sub {
            left: Box::new(self::expression(ctx, left)?),
            right: Box::new(self::expression(ctx, right)?),
        },
        Expr::Mul { left, right } => Expr::Mul {
            left: Box::new(self::expression(ctx, left)?),
            right: Box::new(self::expression(ctx, right)?),
        },
        Expr::Div { left, right } => Expr::Div {
            left: Box::new(self::expression(ctx, left)?),
            right: Box::new(self::expression(ctx, right)?),
        },
        Expr::Mod { left, right } => Expr::Mod {
            left: Box::new(self::expression(ctx, left)?),
            right: Box::new(self::expression(ctx, right)?),
        },
        Expr::Neg { expr } => Expr::Neg {
            expr: Box::new(self::expression(ctx, expr)?),
        },
        Expr::Case {
            when_then,
            else_expr,
        } => Expr::Case {
            when_then: when_then
                .iter()
                .map(|branch| {
                    Ok(WhenThen {
                        when: self::predicate(ctx, &branch.when)?,
                        then: self::expression(ctx, &branch.then)?,
                    })
                })
                .collect::<Result<_, error::PlannerError>>()?,
            else_expr: else_expr
                .as_deref()
                .map(|expression| self::expression(ctx, expression).map(Box::new))
                .transpose()?,
        },
    })
}

fn planning_parameter(
    ctx: &context::PlannerContext,
    name: &str,
) -> Result<PlanningParameter, error::PlannerError> {
    let name = ir::NonEmptyString::new(name).ok_or(error::PlannerError::InvalidEmptyName {
        field: ir::NameField::Param,
    })?;
    // A foreach frame expands object fields into the parameter namespace. The
    // AST declares the container parameter, but not the field names, so every
    // parameter referenced from an enclosed body can be shadowed at runtime.
    if !ctx.late_bound_params.is_empty() {
        return Ok(PlanningParameter::Runtime(name));
    }
    if let Some(value) = ctx.params.values.get(&name) {
        return Ok(PlanningParameter::Literal(value.clone()));
    }
    if let Some(value) = ctx.params.query_values.get(&name) {
        return Ok(PlanningParameter::Literal(PropertyValue::from(value)));
    }
    Ok(PlanningParameter::Runtime(name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use helix_ast::query::QueryValue;

    fn name(value: &str) -> ir::NonEmptyString {
        ir::NonEmptyString::new(value).unwrap()
    }

    #[test]
    fn specialization_recurses_through_predicates_and_expressions() {
        let ctx = context::PlannerContext {
            params: context::ParamBindings::default()
                .with_query_value(name("minimum"), QueryValue::I64(18))
                .with_query_value(name("needle"), QueryValue::String("rust".to_owned()))
                .into(),
            ..context::PlannerContext::default()
        };
        let original = Predicate::and(vec![
            Predicate::gte_param("age", "minimum"),
            Predicate::Contains {
                value: Expr::Property("bio".to_owned()),
                substring: Expr::Case {
                    when_then: vec![WhenThen {
                        when: Predicate::eq_param("age", "minimum"),
                        then: Expr::Param("needle".to_owned()),
                    }],
                    else_expr: Some(Box::new(Expr::Param("needle".to_owned()))),
                },
            },
        ]);

        let specialized = predicate(&ctx, &original).unwrap();

        assert!(!format!("{specialized:?}").contains("Param"));
    }

    #[test]
    fn nested_query_values_specialize_without_index_policy() {
        let value = QueryValue::Array(vec![
            QueryValue::I64(1),
            QueryValue::Object(std::collections::BTreeMap::from([(
                "enabled".to_owned(),
                QueryValue::Bool(true),
            )])),
        ]);
        let ctx = context::PlannerContext {
            params: context::ParamBindings::default()
                .with_query_value(name("values"), value.clone())
                .into(),
            ..context::PlannerContext::default()
        };

        assert_eq!(
            predicate(&ctx, &Predicate::is_in_param("value", "values")).unwrap(),
            Predicate::is_in("value", PropertyValue::from(&value))
        );
    }

    #[test]
    fn active_runtime_scope_preserves_all_parameters() {
        let mut ctx = context::PlannerContext {
            params: context::ParamBindings::default()
                .with_value(name("status"), "static")
                .into(),
            ..context::PlannerContext::default()
        };
        ctx.late_bound_params.insert(name("items"));
        let original = Predicate::and(vec![
            Predicate::eq_param("status", "status"),
            Predicate::is_in_param("group", "groups"),
        ]);

        assert_eq!(predicate(&ctx, &original).unwrap(), original);
    }

    #[test]
    fn grep_patterns_specialize_bound_text_only() {
        let bound = context::PlannerContext {
            params: context::ParamBindings::default()
                .with_query_value(name("p"), QueryValue::String("(".to_owned()))
                .into(),
            ..context::PlannerContext::default()
        };
        let mut late_bound = bound.clone();
        late_bound.late_bound_params.insert(name("items"));
        let constant = |text: &str| PropertyInput::Expr(Expr::Constant(text.into()));
        for (ctx, pattern, expected) in [
            (
                &bound,
                GrepPattern::regex_param("p").case_insensitive(),
                GrepPattern::Regex {
                    text: constant("("),
                    case_insensitive: true,
                },
            ),
            (
                &bound,
                GrepPattern::literal_param("p"),
                GrepPattern::Literal {
                    text: constant("("),
                    case_insensitive: false,
                },
            ),
            (
                &bound,
                GrepPattern::literal_param("other"),
                GrepPattern::literal_param("other"),
            ),
            (
                &late_bound,
                GrepPattern::regex_param("p"),
                GrepPattern::regex_param("p"),
            ),
            (&bound, GrepPattern::regex("a+"), GrepPattern::regex("a+")),
        ] {
            assert_eq!(
                grep_pattern(ctx, &pattern).unwrap(),
                expected,
                "{pattern:?}"
            );
            assert_eq!(
                predicate(ctx, &Predicate::matches("text", pattern.clone())).unwrap(),
                Predicate::matches("text", expected),
            );
        }
        assert!(matches!(
            grep_pattern(&bound, &GrepPattern::regex_param("")),
            Err(error::PlannerError::InvalidEmptyName {
                field: ir::NameField::Param
            })
        ));
    }

    #[test]
    fn search_tenant_value_specializes_non_null_bound_params_only() {
        let bound = context::PlannerContext {
            params: context::ParamBindings::default()
                .with_query_value(name("tenant"), QueryValue::String("t0".to_owned()))
                .with_query_value(name("null_tenant"), QueryValue::Null)
                .with_value(name("int_tenant"), 7_i64)
                .into(),
            ..context::PlannerContext::default()
        };
        let mut late_bound = bound.clone();
        late_bound.late_bound_params.insert(name("items"));

        assert_eq!(search_tenant_value(&bound, None).unwrap(), None);
        assert_eq!(
            search_tenant_value(&bound, Some(&PropertyInput::param("tenant"))).unwrap(),
            Some(PropertyInput::Expr(Expr::Constant(PropertyValue::from(
                "t0"
            ))))
        );
        assert_eq!(
            search_tenant_value(&bound, Some(&PropertyInput::param("int_tenant"))).unwrap(),
            Some(PropertyInput::Expr(Expr::Constant(PropertyValue::I64(7))))
        );
        assert_eq!(
            search_tenant_value(&bound, Some(&PropertyInput::param("null_tenant"))).unwrap(),
            Some(PropertyInput::param("null_tenant"))
        );
        assert_eq!(
            search_tenant_value(&bound, Some(&PropertyInput::Value(PropertyValue::Null))).unwrap(),
            Some(PropertyInput::Value(PropertyValue::Null))
        );
        assert_eq!(
            search_tenant_value(
                &bound,
                Some(&PropertyInput::Expr(Expr::Constant(PropertyValue::Null)))
            )
            .unwrap(),
            Some(PropertyInput::Expr(Expr::Constant(PropertyValue::Null)))
        );
        assert_eq!(
            search_tenant_value(&bound, Some(&PropertyInput::param("missing"))).unwrap(),
            Some(PropertyInput::param("missing"))
        );
        assert_eq!(
            search_tenant_value(&late_bound, Some(&PropertyInput::param("tenant"))).unwrap(),
            Some(PropertyInput::param("tenant"))
        );
        assert!(matches!(
            search_tenant_value(&bound, Some(&PropertyInput::param(""))),
            Err(error::PlannerError::InvalidEmptyName {
                field: ir::NameField::Param
            })
        ));
    }

    #[test]
    fn missing_parameters_remain_runtime_bound_and_empty_names_are_rejected() {
        let original = Predicate::and(vec![
            Predicate::eq_param("status", "missing_status"),
            Predicate::is_in_param("group", "missing_groups"),
        ]);

        assert_eq!(
            predicate(&context::PlannerContext::default(), &original).unwrap(),
            original
        );
        assert!(matches!(
            predicate(
                &context::PlannerContext::default(),
                &Predicate::eq_param("status", "")
            ),
            Err(error::PlannerError::InvalidEmptyName {
                field: ir::NameField::Param
            })
        ));
    }
}
