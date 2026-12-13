use super::super::*;

impl ExecutableDagBuilder<'_> {
    pub(in crate::exec) fn override_step_contract(
        &mut self,
        id: ExecStepId,
        delivered: properties::DeliveredProperties,
        cost: cost::CostVector,
    ) -> Result<(), ExecPlanError> {
        // `push_step` is the only way to add a step and allocates strictly
        // increasing ids, so steps stay sorted by id. A binary search keeps
        // lowering a batch of `n` roots `O(n log n)`; a linear scan per root
        // made it quadratic.
        let index = self
            .steps
            .binary_search_by_key(&id, |step| step.id)
            .map_err(|_| unsupported_selected_alternative(rejection::Reason::UnknownLoweredStep))?;
        let step = &mut self.steps[index];
        step.delivered = delivered;
        step.cost = cost;
        Ok(())
    }
}
