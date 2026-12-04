//! Numeric expression coercion contracts.

use super::*;
use crate::error::{EvaluationError, EvaluationOperand};

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter::stream::eval) fn numeric_binary_values(
        &self,
        left: DbPropertyValue,
        right: DbPropertyValue,
        op: impl FnOnce(f64, f64) -> f64,
    ) -> Result<DbPropertyValue> {
        // Each error is built only on the failing row: this runs per row.
        let Some(left_number) = left.as_f64() else {
            return Err(EvaluationError::OperandType {
                operand: EvaluationOperand::ArithmeticLeft,
                found: left.type_name(),
            }
            .into());
        };
        let Some(right_number) = right.as_f64() else {
            return Err(EvaluationError::OperandType {
                operand: EvaluationOperand::ArithmeticRight,
                found: right.type_name(),
            }
            .into());
        };
        Ok(DbPropertyValue::F64(op(left_number, right_number)))
    }
}
