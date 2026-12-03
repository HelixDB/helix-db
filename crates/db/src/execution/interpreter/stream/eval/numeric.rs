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
        let numeric = |value: DbPropertyValue, operand| {
            value.as_f64().ok_or(EvaluationError::OperandType {
                operand,
                found: value.type_name(),
            })
        };
        let left = numeric(left, EvaluationOperand::ArithmeticLeft)?;
        let right = numeric(right, EvaluationOperand::ArithmeticRight)?;
        Ok(DbPropertyValue::F64(op(left, right)))
    }
}
