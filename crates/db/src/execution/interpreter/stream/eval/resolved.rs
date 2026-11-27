//! Shared scalar structure evaluated with the native frontend's resolved
//! operations. No AST reconstruction or lowering occurs in the row loop.
use super::*;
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

    /// Keep the rows whose decision holds, in order. Index membership may
    /// already decide a row, and the caller may have prefetched the batch's
    /// element records into `resolver`.
    pub(in crate::execution::interpreter::stream) async fn select_native_rows(
        &self,
        rows: Vec<(super::super::RowDecision<'_>, ExecutionRow)>,
        mut resolver: RowValueResolver<'_, 'db>,
    ) -> Result<Vec<ExecutionRow>> {
        use super::super::RowDecision;
        let mut kept = Vec::new();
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
        Ok(kept)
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
                            return value.checked_neg().map(DbPropertyValue::I64).ok_or_else(
                                || HelixDbError::Query("neg expression overflows i64".into()),
                            );
                        }
                        value
                            .as_f64()
                            .map(|value| DbPropertyValue::F64(-value))
                            .ok_or_else(|| {
                                HelixDbError::Query("neg expression must be numeric".into())
                            })
                    }
                }
            }
            E::Binary(operation, left, right) => {
                let left = Box::pin(self.eval_resolved(row, left, resolver)).await?;
                if *operation == B::IntegerRemainder {
                    let left = left.as_i64().ok_or_else(|| {
                        HelixDbError::Query("mod left expression must be i64".into())
                    })?;
                    let right = Box::pin(self.eval_resolved(row, right, resolver))
                        .await?
                        .as_i64()
                        .ok_or_else(|| {
                            HelixDbError::Query("mod right expression must be i64".into())
                        })?;
                    return left
                        .checked_rem(right)
                        .map(DbPropertyValue::I64)
                        .ok_or_else(|| {
                            HelixDbError::Query(
                                "mod expression has zero divisor or overflows i64".into(),
                            )
                        });
                }
                let right = Box::pin(self.eval_resolved(row, right, resolver)).await?;
                Ok(match operation {
                    B::FloatAdd => return self.numeric_binary_values(left, right, |a, b| a + b),
                    B::FloatSubtract => {
                        return self.numeric_binary_values(left, right, |a, b| a - b)
                    }
                    B::FloatMultiply => {
                        return self.numeric_binary_values(left, right, |a, b| a * b)
                    }
                    B::FloatDivide => return self.numeric_binary_values(left, right, |a, b| a / b),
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
                F::EpochMillis => {
                    let [value] = arguments.as_slice() else {
                        unreachable!("epoch millis has one operand")
                    };
                    let value = Box::pin(self.eval_resolved(row, value, resolver)).await?;
                    Ok(epoch_millis(&value).map_or(DbPropertyValue::Null, DbPropertyValue::I64))
                }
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

/// UTC epoch milliseconds of a typed datetime, or of text that is exactly a
/// calendar day `YYYY-MM-DD` (that day's UTC midnight). Everything else,
/// including year or month precision, is not a date.
///
/// Matches the typed query layer's day arithmetic, which counts only values
/// that are datetimes or whole days.
pub(in crate::execution::interpreter) fn epoch_millis(value: &DbPropertyValue) -> Option<i64> {
    let text = match value {
        DbPropertyValue::DateTime(millis) => return Some(*millis),
        DbPropertyValue::String(text) => text.as_bytes(),
        DbPropertyValue::Null
        | DbPropertyValue::Bool(_)
        | DbPropertyValue::I64(_)
        | DbPropertyValue::F64(_)
        | DbPropertyValue::F32(_)
        | DbPropertyValue::Bytes(_)
        | DbPropertyValue::I64Array(_)
        | DbPropertyValue::F64Array(_)
        | DbPropertyValue::F32Array(_)
        | DbPropertyValue::StringArray(_)
        | DbPropertyValue::Array(_)
        | DbPropertyValue::Object(_)
        | DbPropertyValue::DateTimeArray(_) => return None,
    };
    let [y0, y1, y2, y3, b'-', m0, m1, b'-', d0, d1] = *text else {
        return None;
    };
    let digits = |digits: &[u8]| {
        digits.iter().try_fold(0_u32, |value, digit| match digit {
            b'0'..=b'9' => Some(value * 10 + u32::from(digit - b'0')),
            _ => None,
        })
    };
    let year = i32::try_from(digits(&[y0, y1, y2, y3])?).ok()?;
    chrono::NaiveDate::from_ymd_opt(year, digits(&[m0, m1])?, digits(&[d0, d1])?)?
        .and_hms_opt(0, 0, 0)
        .map(|midnight| midnight.and_utc().timestamp_millis())
}

#[cfg(test)]
mod epoch_millis_tests {
    use super::*;

    fn text(value: &str) -> DbPropertyValue {
        DbPropertyValue::String(value.to_owned())
    }

    #[test]
    fn typed_datetimes_pass_through() {
        for millis in [i64::MIN, -1, 0, 1_788_000_000_123, i64::MAX] {
            assert_eq!(
                epoch_millis(&DbPropertyValue::DateTime(millis)),
                Some(millis)
            );
        }
    }

    #[test]
    fn whole_days_are_utc_midnight() {
        assert_eq!(epoch_millis(&text("1970-01-01")), Some(0));
        assert_eq!(epoch_millis(&text("1969-12-31")), Some(-86_400_000));
        assert_eq!(epoch_millis(&text("2026-01-01")), Some(1_767_225_600_000));
        assert_eq!(epoch_millis(&text("2024-02-29")), Some(1_709_164_800_000));
        assert_eq!(epoch_millis(&text("0001-01-01")), Some(-62_135_596_800_000));
    }

    #[test]
    fn anything_else_is_not_a_date() {
        for garbage in [
            "",
            "2026",
            "2026-03",
            "2026-3-01",
            "2026-03-1",
            "2026-13-01",
            "2026-02-30",
            "2025-02-29",
            "2026-00-10",
            "2026-03-00",
            "2026/03/01",
            "+026-03-01",
            "-026-03-01",
            "2026-03-01T00:00:00Z",
            " 2026-03-01",
            "2026-03-01 ",
            "٢٠٢٦-٠٣-٠١",
            "not a date",
        ] {
            assert_eq!(epoch_millis(&text(garbage)), None, "{garbage:?}");
        }
        for value in [
            DbPropertyValue::Null,
            DbPropertyValue::Bool(true),
            DbPropertyValue::I64(1_767_225_600_000),
            DbPropertyValue::F64(1.5),
            DbPropertyValue::Bytes(b"2026-03-01".to_vec()),
            DbPropertyValue::StringArray(vec!["2026-03-01".into()]),
            DbPropertyValue::DateTimeArray(vec![0]),
        ] {
            assert_eq!(epoch_millis(&value), None, "{value:?}");
        }
    }
}
