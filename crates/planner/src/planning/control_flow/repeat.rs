use std::num::NonZeroUsize;

use helix_ast::expr::Predicate;
use helix_ast::traversal::EmitBehavior;

use crate::{error, ir};

/// Convert AST repeat stop settings into the repeat IR contract.
///
/// `plan_predicate` lowers the `until` predicate. It runs only after `times`
/// is validated, so an invalid count is reported before any predicate error.
///
/// ```
/// use helix_planner::{ir, planning::control_flow};
///
/// let plan = |predicate: &helix_ast::expr::Predicate| {
///     Ok(ir::PredicatePlan::new(predicate.clone())?)
/// };
/// assert!(matches!(
///     control_flow::repeat_stop(Some(2), None, plan).unwrap(),
///     ir::RepeatStopPlan::Times { .. }
/// ));
/// ```
pub fn repeat_stop(
    times: Option<usize>,
    until: Option<&Predicate>,
    plan_predicate: impl FnOnce(&Predicate) -> Result<ir::PredicatePlan, error::PlannerError>,
) -> Result<ir::RepeatStopPlan, error::PlannerError> {
    match (times, until) {
        (None, None) => Ok(ir::RepeatStopPlan::MaxDepthOnly),
        (Some(count), None) => Ok(ir::RepeatStopPlan::Times {
            count: positive_repeat_count(error::RepeatCountField::Times, count)?,
        }),
        (None, Some(predicate)) => Ok(ir::RepeatStopPlan::Until {
            predicate: plan_predicate(predicate)?,
        }),
        (Some(count), Some(predicate)) => Ok(ir::RepeatStopPlan::TimesOrUntil {
            count: positive_repeat_count(error::RepeatCountField::Times, count)?,
            predicate: plan_predicate(predicate)?,
        }),
    }
}

/// Convert AST repeat emit settings into the repeat IR contract.
///
/// `plan_predicate` lowers the `emit_if` predicate. It runs only when the emit
/// mode accepts a predicate, so an invalid mode is reported before any
/// predicate error.
pub fn repeat_emit(
    emit: EmitBehavior,
    predicate: Option<&Predicate>,
    plan_predicate: impl FnOnce(&Predicate) -> Result<ir::PredicatePlan, error::PlannerError>,
) -> Result<ir::RepeatEmitPlan, error::PlannerError> {
    match (emit, predicate) {
        (EmitBehavior::None, None) => Ok(ir::RepeatEmitPlan::None),
        (EmitBehavior::Before, None) => Ok(ir::RepeatEmitPlan::Before),
        (EmitBehavior::After, None) => Ok(ir::RepeatEmitPlan::After),
        (EmitBehavior::After, Some(predicate)) => Ok(ir::RepeatEmitPlan::AfterIf {
            predicate: plan_predicate(predicate)?,
        }),
        (EmitBehavior::All, None) => Ok(ir::RepeatEmitPlan::All),
        (emit, Some(_)) => Err(error::PlannerError::InvalidRepeatEmit { emit }),
    }
}

fn positive_repeat_count(
    field: error::RepeatCountField,
    actual: usize,
) -> Result<NonZeroUsize, error::PlannerError> {
    NonZeroUsize::new(actual).ok_or(error::PlannerError::InvalidRepeatCount { field, actual })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Lower a repeat predicate as-is, with no parameter specialization.
    fn plan_predicate(predicate: &Predicate) -> Result<ir::PredicatePlan, error::PlannerError> {
        Ok(ir::PredicatePlan::new(predicate.clone())?)
    }

    #[test]
    fn repeat_stop_encodes_count_and_predicate_variants() {
        assert!(matches!(
            repeat_stop(None, None, plan_predicate).unwrap(),
            ir::RepeatStopPlan::MaxDepthOnly
        ));
        assert!(matches!(
            repeat_stop(Some(2), None, plan_predicate).unwrap(),
            ir::RepeatStopPlan::Times { .. }
        ));
        assert!(matches!(
            repeat_stop(None, Some(&Predicate::eq("done", true)), plan_predicate).unwrap(),
            ir::RepeatStopPlan::Until { .. }
        ));
        assert!(matches!(
            repeat_stop(Some(2), Some(&Predicate::eq("done", true)), plan_predicate).unwrap(),
            ir::RepeatStopPlan::TimesOrUntil { .. }
        ));

        let invalid = repeat_stop(Some(0), None, plan_predicate).unwrap_err();
        assert!(matches!(
            invalid,
            error::PlannerError::InvalidRepeatCount {
                field: error::RepeatCountField::Times,
                actual: 0,
            }
        ));
    }

    #[test]
    fn repeat_emit_encodes_emit_modes_and_rejects_invalid_predicates() {
        assert!(matches!(
            repeat_emit(EmitBehavior::None, None, plan_predicate).unwrap(),
            ir::RepeatEmitPlan::None
        ));
        assert!(matches!(
            repeat_emit(EmitBehavior::Before, None, plan_predicate).unwrap(),
            ir::RepeatEmitPlan::Before
        ));
        assert!(matches!(
            repeat_emit(EmitBehavior::After, None, plan_predicate).unwrap(),
            ir::RepeatEmitPlan::After
        ));
        assert!(matches!(
            repeat_emit(
                EmitBehavior::After,
                Some(&Predicate::eq("emit", true)),
                plan_predicate
            )
            .unwrap(),
            ir::RepeatEmitPlan::AfterIf { .. }
        ));
        assert!(matches!(
            repeat_emit(EmitBehavior::All, None, plan_predicate).unwrap(),
            ir::RepeatEmitPlan::All
        ));
        assert!(matches!(
            repeat_emit(
                EmitBehavior::Before,
                Some(&Predicate::eq("emit", true)),
                plan_predicate
            ),
            Err(error::PlannerError::InvalidRepeatEmit {
                emit: EmitBehavior::Before
            })
        ));
    }

    #[test]
    fn invalid_count_and_emit_mode_are_reported_without_lowering_the_predicate() {
        let predicate = Predicate::eq("done", true);
        let unreachable = |_: &Predicate| -> Result<ir::PredicatePlan, error::PlannerError> {
            unreachable!("predicate lowered before the count or emit mode was checked")
        };
        assert!(matches!(
            repeat_stop(Some(0), Some(&predicate), unreachable),
            Err(error::PlannerError::InvalidRepeatCount {
                field: error::RepeatCountField::Times,
                actual: 0,
            })
        ));
        [EmitBehavior::None, EmitBehavior::Before, EmitBehavior::All]
            .into_iter()
            .for_each(|emit| {
                assert_eq!(
                    repeat_emit(emit, Some(&predicate), unreachable),
                    Err(error::PlannerError::InvalidRepeatEmit { emit })
                );
            });
    }

    #[test]
    fn positive_repeat_count_reports_the_field_that_failed() {
        assert_eq!(
            positive_repeat_count(error::RepeatCountField::Times, 3)
                .unwrap()
                .get(),
            3
        );
        assert!(matches!(
            positive_repeat_count(error::RepeatCountField::MaxDepth, 0),
            Err(error::PlannerError::InvalidRepeatCount {
                field: error::RepeatCountField::MaxDepth,
                actual: 0,
            })
        ));
    }
}
