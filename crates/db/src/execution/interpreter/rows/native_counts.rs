//! A leading MATCH and count projection answered by native count programs
//! ([`r::NativeCounts`]): the counts fill the projection's cells of one row,
//! from which the remaining operators continue.
use super::{memory::Rows, ExecutionContext, Result, RowBuffer};
use crate::execution::interpreter::{ExecutionValue, ReturnedValue};
use helix_planner::relational as r;

impl ExecutionContext<'_> {
    pub(super) async fn native_count_row(
        &mut self,
        counts: &r::NativeCounts,
        program: &r::RowProgram,
        width: usize,
    ) -> Result<Rows> {
        let plan = counts.plan();
        // The program runs under the native frontend's memory contract, whose
        // legacy bitmap paths hold no row-budget reservation.
        let budget = self.row_memory.take();
        let executed = self
            .execute_steps(
                plan.steps(),
                plan.execution_order(),
                plan.root(),
                plan.execution_program(),
            )
            .await;
        self.row_memory = budget;
        executed?;
        let mut returns = self.finish_returns(plan.executable_returns())?;
        let r::Operator::Project { items, .. } = &program.query().operators()[1] else {
            unreachable!("native counts answer a leading count projection");
        };
        assert_eq!(
            items.len(),
            counts.returns().len(),
            "one native count per projection item"
        );
        let mut row = vec![r::Value::Null; width];
        for (item, name) in items.iter().zip(counts.returns()) {
            let Some(ReturnedValue::Present(ExecutionValue::Count(count))) = returns.remove(name)
            else {
                return Err(crate::HelixDbError::InvariantViolation(format!(
                    "native count {name} returned no count"
                ))
                .into());
            };
            row[item.slot.0 as usize] = r::Value::Integer(i64::try_from(count).unwrap_or(i64::MAX));
        }
        let mut output = RowBuffer::new(self.row_budget())?;
        output.push_with(
            size_of::<r::Row>().saturating_add(width.saturating_mul(size_of::<r::Value>())),
            || row,
        )?;
        Ok(output.finish())
    }
}
