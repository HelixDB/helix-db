mod expr;
mod predicate;
mod property;
mod sets;

use helix_ast::expr::{CompareOp, Expr, Predicate};
use helix_ast::value::PropertyValue;
use helix_planner::context;

use super::super::super::test_support;
use super::*;

/// Test entry points for exercising native syntax through production lowering.
impl ExecutionContext<'_> {
    async fn eval_expr(&self, row: &ExecutionRow, expr: &Expr) -> Result<DbPropertyValue> {
        let plan = ir::ExprPlan::new(expr.clone())
            .map_err(|error| HelixDbError::Query(error.to_string()))?;
        self.eval_expr_plan(row, &plan).await
    }

    async fn eval_predicate(&self, row: &ExecutionRow, predicate: &Predicate) -> Result<bool> {
        let plan =
            ir::PredicatePlan::new(predicate.clone()).expect("test predicate is a valid plan");
        self.eval_predicate_plan(row, &plan).await
    }
}

fn name(value: &str) -> ir::NonEmptyString {
    ir::NonEmptyString::new(value).expect("valid test name")
}

fn current_node(id: u64) -> ExecutionRow {
    ExecutionRow::current(ElementRef::Node(id))
}

fn current_edge(id: u64) -> ExecutionRow {
    ExecutionRow::current(ElementRef::Edge(id))
}
