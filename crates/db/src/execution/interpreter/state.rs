//! Execution state, output binding, and condition contracts.
//!
//! The scheduler owns step order. This module owns the interpreter-visible
//! state transitions that make named variables, root outputs, and conditional
//! execution observable.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::*;

impl<'db> ExecutionContext<'db> {
    /// Finishes execution keeping the root output, unreturned variables and
    /// requested returns, for callers that inspect the whole result.
    ///
    /// When the root step binds a returned variable, both `last` and the
    /// return own one copy of that value: two owned results cannot share it.
    /// Callers that only need the returns use [`Self::finish_returns`].
    pub(in crate::execution::interpreter) fn finish(
        &mut self,
        root: exec::ExecStepId,
        returns: &exec::ExecutableReturns,
    ) -> Result<ExecutionResult> {
        self.step_output_uses.remove(&root);
        let last = self.step_outputs.remove(&root);
        let returns = self.take_returns(returns)?;
        Ok(ExecutionResult {
            last,
            variables: std::mem::take(&mut self.variables).into_values(),
            returns,
        })
    }

    /// Finishes execution keeping only the requested returns.
    ///
    /// Every retained step output is released first, so a returned value
    /// whose other owner was a step output (the root step binding the
    /// returned variable, or any observed bound step) moves out without a
    /// copy.
    pub(in crate::execution::interpreter) fn finish_returns(
        &mut self,
        returns: &exec::ExecutableReturns,
    ) -> Result<ReturnedValues> {
        drop(std::mem::take(&mut self.step_outputs));
        self.take_returns(returns)
    }

    /// Moves requested returns out of the variable table. A value is copied
    /// only while another live interpreter location still shares it.
    fn take_returns(&mut self, returns: &exec::ExecutableReturns) -> Result<ReturnedValues> {
        match returns {
            exec::ExecutableReturns::None => Ok(BTreeMap::new()),
            exec::ExecutableReturns::Variables(returns) => returns
                .as_ref()
                .iter()
                .map(|planned| {
                    let shape = self
                        .variable_return_shapes
                        .get(planned.name())
                        .copied()
                        .unwrap_or_else(|| planned.shape());
                    let value = match self.variables.remove(planned.name()) {
                        Some(value) if value.is_empty() => match shape {
                            exec::ReturnShape::List => ReturnedValue::EmptyList,
                            exec::ReturnShape::Scalar => ReturnedValue::Present(value),
                        },
                        Some(value) => ReturnedValue::Present(value),
                        None => match planned.shape() {
                            exec::ReturnShape::List => ReturnedValue::EmptyList,
                            exec::ReturnShape::Scalar => {
                                return Err(missing_variable("return variable", planned.name()));
                            }
                        },
                    };
                    Ok((planned.name().clone(), value))
                })
                .collect(),
        }
    }

    /// Retains a completed step only where the validated plan can observe it.
    pub(in crate::execution::interpreter) fn record_step_value(
        &mut self,
        step: &exec::ExecStep,
        value: ExecutionValue,
    ) {
        let step_is_observed = self.step_output_uses.contains_key(&step.id);
        match (&step.output, step_is_observed) {
            (ir::BatchOutputPlan::Discard, false) => {}
            (ir::BatchOutputPlan::Discard, true) => {
                self.step_outputs.insert(step.id, value);
            }
            (ir::BatchOutputPlan::Bind(name), false) => {
                Arc::make_mut(&mut self.variable_return_shapes)
                    .insert(name.clone(), step.inferred_return_shape());
                self.variables.insert(name.clone(), value);
            }
            (ir::BatchOutputPlan::Bind(name), true) => {
                Arc::make_mut(&mut self.variable_return_shapes)
                    .insert(name.clone(), step.inferred_return_shape());
                let (variable, step_output) = ExecutionValueSlot::from(value).fork();
                self.variables.insert_slot(name.clone(), variable);
                self.step_outputs.insert_slot(step.id, step_output);
            }
        }
    }

    pub(in crate::execution::interpreter) fn condition_allows(
        &self,
        condition: &exec::ExecCondition,
    ) -> Result<bool> {
        match condition {
            exec::ExecCondition::Always => Ok(true),
            exec::ExecCondition::Variable(condition) => self.variable_condition_allows(condition),
            exec::ExecCondition::PreviousStepNotEmpty { dependency } => Ok(self
                .step_outputs
                .get(dependency)
                .is_some_and(|value| !value.is_empty())),
        }
    }

    pub(in crate::execution::interpreter) fn variable_value(
        &self,
        name: &ir::NonEmptyString,
    ) -> Result<&ExecutionValue> {
        self.variables
            .get(name)
            .ok_or_else(|| missing_variable("variable", name))
    }

    fn variable_condition_allows(
        &self,
        condition: &ir::BatchVariableConditionPlan,
    ) -> Result<bool> {
        match condition {
            ir::BatchVariableConditionPlan::VarNotEmpty(name) => {
                Ok(!self.variable_value(name)?.is_empty())
            }
            ir::BatchVariableConditionPlan::VarEmpty(name) => {
                Ok(self.variable_value(name)?.is_empty())
            }
            ir::BatchVariableConditionPlan::VarMinSize(name, size) => {
                Ok(self.variable_value(name)?.len() >= size.get())
            }
        }
    }
}

fn missing_variable(kind: &str, name: &ir::NonEmptyString) -> HelixDbError {
    HelixDbError::Query(format!("{kind} `{name}` is not bound"))
}

#[cfg(test)]
mod tests;
