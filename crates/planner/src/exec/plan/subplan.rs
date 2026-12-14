use serde::{Deserialize, Serialize};

use crate::ir;

use crate::exec::validation::execution_order;
use crate::exec::{ExecExecutionOrder, ExecPlanError, ExecStep, ExecStepId};

/// Validated executable subplan used by nested operators.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "ExecutableSubplanUnchecked")]
pub struct ExecutableSubplan {
    /// DAG steps.
    steps: ir::AtLeast<ExecStep, 1>,
    /// Root step.
    root: ExecStepId,
    /// Deterministic interpreter-ready execution stages, derived during
    /// validation and skipped in serde because it is redundant with `steps`.
    #[serde(skip)]
    execution_order: ExecExecutionOrder,
    #[serde(skip)]
    program: crate::exec::ExecProgram,
}

impl ExecutableSubplan {
    /// Build and validate an executable subplan.
    pub fn new(steps: ir::AtLeast<ExecStep, 1>, root: ExecStepId) -> Result<Self, ExecPlanError> {
        let execution_order = execution_order(&steps, root)?;
        let program = crate::exec::ExecProgram::derive(steps.as_ref(), &execution_order, root);
        Ok(Self {
            steps,
            root,
            execution_order,
            program,
        })
    }

    /// DAG steps in stable ID order chosen by the planner.
    pub fn steps(&self) -> &[ExecStep] {
        self.steps.as_ref()
    }

    /// Root step.
    pub const fn root(&self) -> ExecStepId {
        self.root
    }

    /// Demand-driven regions derived from the validated steps.
    pub const fn execution_program(&self) -> &crate::exec::ExecProgram {
        &self.program
    }

    /// Deterministic interpreter-ready execution stages.
    pub fn execution_order(&self) -> ExecExecutionOrder {
        self.execution_order.clone()
    }

    pub(in crate::exec) fn into_parts(self) -> (ir::AtLeast<ExecStep, 1>, ExecStepId) {
        (self.steps, self.root)
    }
}

#[derive(Debug, Deserialize)]
struct ExecutableSubplanUnchecked {
    steps: ir::AtLeast<ExecStep, 1>,
    root: ExecStepId,
}

impl TryFrom<ExecutableSubplanUnchecked> for ExecutableSubplan {
    type Error = ExecPlanError;

    fn try_from(value: ExecutableSubplanUnchecked) -> Result<Self, Self::Error> {
        Self::new(value.steps, value.root)
    }
}
