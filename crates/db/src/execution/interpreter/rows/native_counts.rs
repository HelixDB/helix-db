//! A leading MATCH and count projection answered by a native count program
//! ([`r::NativeCounts`]): its count fills every projection cell of one row,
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
        // The program runs outside the request's row budget, exactly as the
        // same count runs on the native frontend. Its native count paths hold
        // their id bitmaps unbudgeted and assert that none carries a
        // reservation (`Bitmap::into_unbudgeted`), so they cannot run under the
        // budget until they hold budgeted bitmaps. Until then:
        // - `Limits::memory_bytes` does not bound the program;
        // - `peak_memory_bytes` and `reads` leave it out, reporting only the
        //   count row.
        // The program holds the label, edge-type or index bitmaps it decodes,
        // and a one-hop count streams adjacency from its anchor's bitmap. It
        // holds no row or record per counted element, unlike row mode.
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
        let returned = counts.returned();
        let Some(ReturnedValue::Present(ExecutionValue::Count(count))) = returns.remove(returned)
        else {
            return Err(crate::HelixDbError::InvariantViolation(format!(
                "native count {returned} returned no count"
            ))
            .into());
        };
        let count = i64::try_from(count).map_err(|_| {
            crate::HelixDbError::InvariantViolation(format!(
                "native count {count} exceeds the integer range"
            ))
        })?;
        let r::Operator::Project { items, .. } = &program.query().operators()[1] else {
            unreachable!("native counts answer a leading count projection");
        };
        // Every item counts the MATCH's rows.
        let mut row = vec![r::Value::Null; width];
        items
            .iter()
            .for_each(|item| row[item.slot.0 as usize] = r::Value::Integer(count));
        let mut output = RowBuffer::new(self.row_budget())?;
        output.push_with(
            size_of::<r::Row>().saturating_add(width.saturating_mul(size_of::<r::Value>())),
            || row,
        )?;
        Ok(output.finish())
    }
}
