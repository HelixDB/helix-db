//! Shared scalar structure evaluated with the native frontend's resolved
//! operations. No AST reconstruction or lowering occurs in the row loop.
use super::*;
use crate::error::{
    DivisionOperation, EvaluationError, EvaluationOperand, FloatOperation, IntegerOperation,
};
use helix_planner::ir::native;
use std::cmp::Ordering;

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter) async fn eval_expr_plan(
        &self,
        row: &ExecutionRow,
        plan: &ir::ExprPlan,
    ) -> Result<DbPropertyValue> {
        let mut resolver = RowValueResolver::new(self);
        // Keep the recursive scalar future out of every enclosing access frame.
        Box::pin(self.eval_resolved(row, plan.resolved(), &mut resolver)).await
    }

    pub(in crate::execution::interpreter) async fn eval_predicate_plan(
        &self,
        row: &ExecutionRow,
        plan: &ir::PredicatePlan,
    ) -> Result<bool> {
        self.eval_resolved_predicate(row, plan.resolved(), &mut RowValueResolver::new(self))
            .await
    }

    /// [`Self::eval_predicate_plan`] for a scanned row: given `record`, the
    /// stored record of the row's current element that the caller already
    /// read from this request's view, the predicate reads it instead of
    /// storage. Only a caller that cannot have written the element since
    /// reading it may pass its record. The record is accounted for as the
    /// storage read it replaces, and only if the predicate reads it.
    ///
    /// `buffers` holds aligned record copies the caller reuses across rows.
    ///
    /// # Panics
    ///
    /// If `record` is given for a row without a current element.
    pub(in crate::execution::interpreter) async fn eval_predicate_plan_on_record(
        &self,
        row: &ExecutionRow,
        plan: &ir::PredicatePlan,
        record: Option<storage::ScannedRecord>,
        buffers: &mut crate::encoding::v2::values::property::view::Buffers,
    ) -> Result<bool> {
        let record = record.map(|record| {
            let element = row
                .current
                .clone()
                .expect("a scanned record belongs to its row's current element");
            (element, record)
        });
        let mut resolver = RowValueResolver::with_record(self, record, std::mem::take(buffers));
        let accepted = self
            .eval_resolved_predicate(row, plan.resolved(), &mut resolver)
            .await;
        *buffers = resolver.into_buffers();
        accepted
    }

    async fn eval_resolved_predicate(
        &self,
        row: &ExecutionRow,
        expression: &native::Expression,
        resolver: &mut RowValueResolver<'_, 'db>,
    ) -> Result<bool> {
        let DbPropertyValue::Bool(value) =
            Box::pin(self.eval_resolved(row, expression, resolver)).await?
        else {
            return Err(HelixDbError::InvariantViolation(
                "native predicate resolved to a non-boolean".into(),
            ));
        };
        Ok(value)
    }

    /// Append the rows whose decision holds to `kept`, in order. Index
    /// membership may already decide a row, and the caller may have
    /// prefetched the batch's element records into `resolver`.
    ///
    /// Rows are decided one at a time, so on an error `kept` holds exactly
    /// the rows kept before the first failing row.
    pub(in crate::execution::interpreter::stream) async fn select_native_rows(
        &self,
        rows: Vec<(super::super::RowDecision<'_>, ExecutionRow)>,
        mut resolver: RowValueResolver<'_, 'db>,
        kept: &mut Vec<ExecutionRow>,
    ) -> Result<()> {
        use super::super::RowDecision;
        for (decision, row) in rows {
            self.check_execution_deadline()?;
            let keep = match decision {
                RowDecision::Keep => true,
                RowDecision::Drop => false,
                // The root is awaited in place; only nested operands box.
                RowDecision::Evaluate(predicate) => {
                    let DbPropertyValue::Bool(value) = self
                        .eval_resolved(&row, predicate.resolved(), &mut resolver)
                        .await?
                    else {
                        return Err(HelixDbError::InvariantViolation(
                            "native predicate resolved to a non-boolean".into(),
                        ));
                    };
                    value
                }
            };
            if keep {
                kept.push(row);
            }
        }
        Ok(())
    }

    pub(in crate::execution::interpreter::stream) async fn eval_resolved(
        &self,
        row: &ExecutionRow,
        expression: &native::Expression,
        resolver: &mut RowValueResolver<'_, 'db>,
    ) -> Result<DbPropertyValue> {
        use native::{Binary as B, Expression as E, Function as F, Unary as U};
        match expression {
            E::Literal(value) => Ok(super::super::values::ast_to_db_value(value.clone())),
            E::Parameter(name) => self
                .param_value(&ir::NonEmptyString::new(name.clone()).expect("validated parameter")),
            E::Property(current, key) => {
                assert_eq!(
                    current.as_ref(),
                    &E::Slot(native::CURRENT),
                    "native property uses current slot"
                );
                let key = ir::NonEmptyString::new(key.clone()).expect("validated property");
                Ok(resolver
                    .row_property(row, &key)
                    .await?
                    .unwrap_or(DbPropertyValue::Null))
            }
            E::Unary(operation, value) => {
                let value = Box::pin(self.eval_resolved(row, value, resolver)).await?;
                match operation {
                    U::IsNull => Ok(DbPropertyValue::Bool(matches!(
                        value,
                        DbPropertyValue::Null
                    ))),
                    U::IsNotNull => Ok(DbPropertyValue::Bool(!matches!(
                        value,
                        DbPropertyValue::Null
                    ))),
                    U::Not => {
                        let DbPropertyValue::Bool(value) = value else {
                            unreachable!("validated boolean operand")
                        };
                        Ok(DbPropertyValue::Bool(!value))
                    }
                    U::Negate => {
                        if let Some(value) = value.as_i64() {
                            let Some(negated) = value.checked_neg() else {
                                return Err(EvaluationError::IntegerOverflow {
                                    operation: IntegerOperation::Negation,
                                }
                                .into());
                            };
                            return Ok(DbPropertyValue::I64(negated));
                        }
                        let Some(value) = value.as_f64() else {
                            return Err(EvaluationError::OperandType {
                                operand: EvaluationOperand::Negation,
                                found: value.type_name(),
                            }
                            .into());
                        };
                        // A stored infinity or NaN is the only non-finite
                        // operand; see the arithmetic contract in `numeric`.
                        if !value.is_finite() {
                            return Err(EvaluationError::NonFinite {
                                operation: FloatOperation::Negation,
                            }
                            .into());
                        }
                        Ok(DbPropertyValue::F64(-value))
                    }
                }
            }
            E::Binary(operation, left, right) => {
                let left = Box::pin(self.eval_resolved(row, left, resolver)).await?;
                if *operation == B::IntegerRemainder {
                    let Some(dividend) = left.as_i64() else {
                        return Err(EvaluationError::OperandType {
                            operand: EvaluationOperand::RemainderLeft,
                            found: left.type_name(),
                        }
                        .into());
                    };
                    let right = Box::pin(self.eval_resolved(row, right, resolver)).await?;
                    let Some(divisor) = right.as_i64() else {
                        return Err(EvaluationError::OperandType {
                            operand: EvaluationOperand::RemainderRight,
                            found: right.type_name(),
                        }
                        .into());
                    };
                    if divisor == 0 {
                        return Err(EvaluationError::ZeroDivisor {
                            operation: DivisionOperation::Remainder,
                        }
                        .into());
                    }
                    // Only `i64::MIN % -1` overflows once the divisor is nonzero.
                    let Some(remainder) = dividend.checked_rem(divisor) else {
                        return Err(EvaluationError::IntegerOverflow {
                            operation: IntegerOperation::Remainder,
                        }
                        .into());
                    };
                    return Ok(DbPropertyValue::I64(remainder));
                }
                let right = Box::pin(self.eval_resolved(row, right, resolver)).await?;
                Ok(match operation {
                    B::Float(operation) => {
                        return super::numeric::float_arithmetic(*operation, left, right)
                    }
                    B::IntegerRemainder => {
                        unreachable!("remainder evaluates operand types before the next operand")
                    }
                    B::Equal => DbPropertyValue::Bool(left.eq_value(&right)),
                    B::NotEqual => DbPropertyValue::Bool(!left.eq_value(&right)),
                    B::Less => DbPropertyValue::Bool(left.compare(&right) == Some(Ordering::Less)),
                    B::LessEqual => DbPropertyValue::Bool(matches!(
                        left.compare(&right),
                        Some(Ordering::Less | Ordering::Equal)
                    )),
                    B::Greater => {
                        DbPropertyValue::Bool(left.compare(&right) == Some(Ordering::Greater))
                    }
                    B::GreaterEqual => DbPropertyValue::Bool(matches!(
                        left.compare(&right),
                        Some(Ordering::Greater | Ordering::Equal)
                    )),
                    B::StartsWith => DbPropertyValue::Bool(
                        left.as_str()
                            .zip(right.as_str())
                            .is_some_and(|(a, b)| a.starts_with(b)),
                    ),
                    B::EndsWith => DbPropertyValue::Bool(
                        left.as_str()
                            .zip(right.as_str())
                            .is_some_and(|(a, b)| a.ends_with(b)),
                    ),
                    B::Contains => DbPropertyValue::Bool(
                        left.as_str()
                            .zip(right.as_str())
                            .is_some_and(|(a, b)| a.contains(b)),
                    ),
                    B::Matches {
                        kind,
                        case_insensitive,
                    } => {
                        let DbPropertyValue::String(text) = right else {
                            return Err(HelixDbError::InvalidGrepPattern(format!(
                                "pattern text must be a string, got {right:?}"
                            )));
                        };
                        // The pattern is checked even when the value cannot
                        // match, so a bad parameter fails on every row.
                        let matcher = self.grep_matchers.search(helix_grep::Pattern {
                            kind: (*kind).into(),
                            text: &text,
                            case_insensitive: *case_insensitive,
                        })?;
                        DbPropertyValue::Bool(
                            left.as_str().is_some_and(|value| matcher.is_match(value)),
                        )
                    }
                    B::MembershipOrScalarEquality => {
                        DbPropertyValue::Bool(property_value_is_in(&left, &right))
                    }
                })
            }
            E::Function(function, arguments) => match function {
                F::SaturatingId => {
                    assert_eq!(
                        arguments.as_slice(),
                        &[E::Slot(native::CURRENT)],
                        "native id input"
                    );
                    row.current
                        .as_ref()
                        .map(|element| {
                            DbPropertyValue::I64(element.id().try_into().unwrap_or(i64::MAX))
                        })
                        .ok_or_else(|| {
                            HelixDbError::Query("id expression has no current element".into())
                        })
                }
                // The statement clock, read once, so every row and write of
                // one request reads the same instant.
                F::Timestamp => Ok(DbPropertyValue::I64(self.statement_time)),
                F::DateTimeNow => Ok(DbPropertyValue::DateTime(self.statement_time)),
                F::HasProperty(key) => {
                    assert_eq!(
                        arguments.as_slice(),
                        &[E::Slot(native::CURRENT)],
                        "native property input"
                    );
                    let key = ir::NonEmptyString::new(key.clone()).expect("validated property");
                    Ok(DbPropertyValue::Bool(
                        resolver.row_property(row, &key).await?.is_some(),
                    ))
                }
                F::Between => {
                    let [value, min, max] = arguments.as_slice() else {
                        unreachable!("validated range arity")
                    };
                    let value = Box::pin(self.eval_resolved(row, value, resolver)).await?;
                    let min = Box::pin(self.eval_resolved(row, min, resolver)).await?;
                    if !matches!(
                        value.compare(&min),
                        Some(Ordering::Greater | Ordering::Equal)
                    ) {
                        return Ok(DbPropertyValue::Bool(false));
                    }
                    let max = Box::pin(self.eval_resolved(row, max, resolver)).await?;
                    Ok(DbPropertyValue::Bool(matches!(
                        value.compare(&max),
                        Some(Ordering::Less | Ordering::Equal)
                    )))
                }
                F::All | F::Any => {
                    let all = matches!(function, F::All);
                    for child in arguments {
                        let DbPropertyValue::Bool(value) =
                            Box::pin(self.eval_resolved(row, child, resolver)).await?
                        else {
                            unreachable!("validated boolean operand")
                        };
                        if value != all {
                            return Ok(DbPropertyValue::Bool(value));
                        }
                    }
                    Ok(DbPropertyValue::Bool(all))
                }
            },
            E::Case {
                branches,
                otherwise,
            } => {
                for (condition, value) in branches {
                    let DbPropertyValue::Bool(condition) =
                        Box::pin(self.eval_resolved(row, condition, resolver)).await?
                    else {
                        unreachable!("validated CASE predicate")
                    };
                    if condition {
                        return Box::pin(self.eval_resolved(row, value, resolver)).await;
                    }
                }
                Box::pin(self.eval_resolved(row, otherwise, resolver)).await
            }
            E::Slot(_)
            | E::SimpleCase(_)
            | E::Index(..)
            | E::Slice { .. }
            | E::Aggregate { .. }
            | E::List(_)
            | E::Map(_)
            | E::HasLabel(..) => {
                unreachable!("native adapter only constructs supported expression contracts")
            }
            // Native conjunctions use `All` and `Any`; its connective is uninhabited.
            E::Connective(never, _) => match *never {},
        }
    }
}
