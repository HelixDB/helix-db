use helix_ast::value::PropertyValue;
use helix_planner::ir;

use super::super::{stream, ExecutionContext, ExecutionRow, ExecutionValue};
use crate::encoding::property::property_value::PropertyValue as DbPropertyValue;
use crate::error::{
    EvaluationError, EvaluationOperand, FloatOperation, HelixDbError, IntegerOperation, Result,
};

impl<'db> ExecutionContext<'db> {
    pub(super) fn with_sack(
        &self,
        input: ExecutionValue,
        initial: &PropertyValue,
    ) -> Result<ExecutionValue> {
        let value = stream::ast_to_db_value(initial.clone());
        Ok(ExecutionValue::Stream(
            self.stream_rows(input, "with_sack")?
                .into_iter()
                .map(|mut row| {
                    row.set_sack(value.clone());
                    row
                })
                .collect(),
        ))
    }

    pub(super) async fn sack_set(
        &self,
        input: ExecutionValue,
        property: &ir::NonEmptyString,
    ) -> Result<ExecutionValue> {
        let mut output = Vec::new();
        for mut row in self.stream_rows(input, "sack_set")? {
            match self.row_property(&row, property).await? {
                Some(value) => row.set_sack(value),
                None => row.clear_sack(),
            }
            output.push(row);
        }
        Ok(ExecutionValue::Stream(output))
    }

    pub(super) async fn sack_add(
        &self,
        input: ExecutionValue,
        property: &ir::NonEmptyString,
    ) -> Result<ExecutionValue> {
        let mut output = Vec::new();
        for mut row in self.stream_rows(input, "sack_add")? {
            if let Some(value) = self.row_property(&row, property).await? {
                row.set_sack(add_sack_value(row.sack.value(), &value)?);
            }
            output.push(row);
        }
        Ok(ExecutionValue::Stream(output))
    }

    pub(super) fn sack_get(&self, input: ExecutionValue) -> Result<ExecutionValue> {
        Ok(ExecutionValue::Stream(
            self.stream_rows(input, "sack_get")?
                .into_iter()
                .map(ExecutionRow::mark_sack_visible)
                .collect(),
        ))
    }
}

fn add_sack_value(
    sack: Option<&DbPropertyValue>,
    value: &DbPropertyValue,
) -> Result<DbPropertyValue> {
    let Some(sack) = sack else {
        // The first value starts the sum, so it must be finite like every
        // later addend: a stored infinity or NaN fails here too.
        return match numeric_sack_value(value) {
            Some(number) if !number.as_f64().is_finite() => {
                Err(EvaluationError::NonFiniteOperand {
                    operation: FloatOperation::SackAdd,
                }
                .into())
            }
            Some(_) => Ok(value.clone()),
            None => Err(non_numeric_sack_error(
                EvaluationOperand::SackProperty,
                value,
            )),
        };
    };
    match (numeric_sack_value(sack), numeric_sack_value(value)) {
        (Some(SackNumber::I64(left)), Some(SackNumber::I64(right))) => left
            .checked_add(right)
            .map(DbPropertyValue::I64)
            .ok_or_else(|| {
                EvaluationError::IntegerOverflow {
                    operation: IntegerOperation::SackAdd,
                }
                .into()
            }),
        // Like native `add`, a stored infinity or NaN, or a sum past the
        // `f64` range, fails rather than yield a value JSON cannot carry.
        (Some(left), Some(right)) => {
            let (left, right) = (left.as_f64(), right.as_f64());
            if !(left.is_finite() && right.is_finite()) {
                return Err(EvaluationError::NonFiniteOperand {
                    operation: FloatOperation::SackAdd,
                }
                .into());
            }
            let sum = left + right;
            if !sum.is_finite() {
                return Err(EvaluationError::NonFiniteResult {
                    operation: FloatOperation::SackAdd,
                }
                .into());
            }
            Ok(DbPropertyValue::F64(sum))
        }
        (None, _) => Err(non_numeric_sack_error(EvaluationOperand::CurrentSack, sack)),
        (_, None) => Err(non_numeric_sack_error(
            EvaluationOperand::SackProperty,
            value,
        )),
    }
}

#[derive(Debug, Clone, Copy)]
enum SackNumber {
    I64(i64),
    F64(f64),
}

impl SackNumber {
    fn as_f64(self) -> f64 {
        match self {
            Self::I64(value) => value as f64,
            Self::F64(value) => value,
        }
    }
}

fn numeric_sack_value(value: &DbPropertyValue) -> Option<SackNumber> {
    match value {
        DbPropertyValue::I64(value) => Some(SackNumber::I64(*value)),
        DbPropertyValue::F64(value) | DbPropertyValue::F32(value) => Some(SackNumber::F64(*value)),
        DbPropertyValue::Null
        | DbPropertyValue::Bool(_)
        | DbPropertyValue::DateTime(_)
        | DbPropertyValue::String(_)
        | DbPropertyValue::Bytes(_)
        | DbPropertyValue::I64Array(_)
        | DbPropertyValue::F64Array(_)
        | DbPropertyValue::F32Array(_)
        | DbPropertyValue::StringArray(_)
        | DbPropertyValue::Array(_)
        | DbPropertyValue::Object(_)
        | DbPropertyValue::DateTimeArray(_) => None,
    }
}

fn non_numeric_sack_error(operand: EvaluationOperand, value: &DbPropertyValue) -> HelixDbError {
    EvaluationError::OperandType {
        operand,
        found: value.type_name(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sack_addition_preserves_integer_results_and_promotes_mixed_numbers() {
        assert_eq!(
            add_sack_value(Some(&DbPropertyValue::I64(2)), &DbPropertyValue::I64(3)).unwrap(),
            DbPropertyValue::I64(5)
        );
        assert_eq!(
            add_sack_value(Some(&DbPropertyValue::I64(2)), &DbPropertyValue::F64(0.5)).unwrap(),
            DbPropertyValue::F64(2.5)
        );
        assert_eq!(
            add_sack_value(None, &DbPropertyValue::F32(1.25)).unwrap(),
            DbPropertyValue::F32(1.25)
        );
    }

    #[test]
    fn sack_addition_rejects_overflow_and_non_numeric_values() {
        let string = || DbPropertyValue::String("bad".to_string());
        for (sack, value, expected, message) in [
            (
                Some(DbPropertyValue::I64(i64::MAX)),
                DbPropertyValue::I64(1),
                EvaluationError::IntegerOverflow {
                    operation: IntegerOperation::SackAdd,
                },
                "sack_add overflows i64",
            ),
            (
                None,
                string(),
                EvaluationError::OperandType {
                    operand: EvaluationOperand::SackProperty,
                    found: "String",
                },
                "sack_add property must be numeric, got String",
            ),
            (
                Some(string()),
                DbPropertyValue::I64(1),
                EvaluationError::OperandType {
                    operand: EvaluationOperand::CurrentSack,
                    found: "String",
                },
                "sack_add current sack must be numeric, got String",
            ),
            (
                Some(DbPropertyValue::I64(1)),
                string(),
                EvaluationError::OperandType {
                    operand: EvaluationOperand::SackProperty,
                    found: "String",
                },
                "sack_add property must be numeric, got String",
            ),
        ]
        .into_iter()
        .chain(std::iter::once((
            Some(DbPropertyValue::F64(f64::MAX)),
            DbPropertyValue::F64(f64::MAX),
            EvaluationError::NonFiniteResult {
                operation: FloatOperation::SackAdd,
            },
            "sack_add result is not a finite number",
        )))
        .chain(
            // A stored infinity or NaN fails as either addend, and as the
            // first value of an unset sack.
            [
                (
                    Some(DbPropertyValue::I64(1)),
                    DbPropertyValue::F64(f64::INFINITY),
                ),
                (
                    Some(DbPropertyValue::F64(f64::NAN)),
                    DbPropertyValue::I64(1),
                ),
                (
                    Some(DbPropertyValue::F32(f64::NEG_INFINITY)),
                    DbPropertyValue::F64(1.0),
                ),
                // `inf + -inf` and `1 + NaN` read the operand first.
                (
                    Some(DbPropertyValue::F64(f64::INFINITY)),
                    DbPropertyValue::F64(f64::NEG_INFINITY),
                ),
                (None, DbPropertyValue::F64(f64::INFINITY)),
                (None, DbPropertyValue::F64(f64::NEG_INFINITY)),
                (None, DbPropertyValue::F64(f64::NAN)),
                (None, DbPropertyValue::F32(f64::INFINITY)),
            ]
            .map(|(sack, value)| {
                (
                    sack,
                    value,
                    EvaluationError::NonFiniteOperand {
                        operation: FloatOperation::SackAdd,
                    },
                    "sack_add operand is not a finite number",
                )
            }),
        ) {
            let error = add_sack_value(sack.as_ref(), &value).unwrap_err();
            assert_eq!(error.to_string(), format!("Query error: {message}"));
            assert!(
                matches!(error, HelixDbError::Evaluation(actual) if actual == expected),
                "{message}"
            );
        }
        assert_eq!(
            add_sack_value(
                Some(&DbPropertyValue::F64(f64::MAX)),
                &DbPropertyValue::I64(0)
            )
            .unwrap(),
            DbPropertyValue::F64(f64::MAX)
        );
    }
}
