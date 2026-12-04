//! Native arithmetic contract.
//!
//! `add`, `sub`, `mul` and `div` widen numeric operands to `f64` and return a
//! finite `f64`. A zero divisor or a result outside the `f64` range fails the
//! query with `arithmetic_error` (HTTP 400) instead of yielding infinity or
//! NaN: a native response carries floats as plain JSON numbers, which cannot
//! hold them, so such a value would be returned as `null` while a filter or
//! sort still saw a number. `modulo` and `neg` report a zero divisor or an
//! `i64` overflow the same way.

use super::*;
use crate::error::{DivisionOperation, EvaluationError, EvaluationOperand, FloatOperation};
use helix_planner::ir::native::Arithmetic;

pub(super) fn float_arithmetic(
    operation: Arithmetic,
    left: DbPropertyValue,
    right: DbPropertyValue,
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
    let value = operation.apply(left_number, right_number);
    if value.is_finite() {
        return Ok(DbPropertyValue::F64(value));
    }
    Err(match operation {
        Arithmetic::Divide if right_number == 0.0 => EvaluationError::ZeroDivisor {
            operation: DivisionOperation::Division,
        },
        Arithmetic::Add | Arithmetic::Subtract | Arithmetic::Multiply | Arithmetic::Divide => {
            EvaluationError::NonFinite {
                operation: FloatOperation::Arithmetic(operation),
            }
        }
    }
    .into())
}
