//! Caller-owned stop signal for one planning request.

/// Lets the caller stop a planning request, for example once its deadline
/// passes or its client goes away.
///
/// The planner asks between bounded units of work: before each batch entry it
/// translates, root it seeds, memo task it explores, root it selects and entry
/// it lowers. Once asked to stop, planning fails with
/// [`crate::error::PlannerError::PlanningStopped`]. The planner never reads a
/// clock itself, so a control decides only whether planning finishes, never
/// which plan it produces.
///
/// Any `Fn() -> bool` is a control:
///
/// ```
/// use std::sync::atomic::{AtomicBool, Ordering};
///
/// use helix_planner::context::PlanningControl;
///
/// let cancelled = AtomicBool::new(false);
/// let control = || cancelled.load(Ordering::Relaxed);
/// assert!(!control.should_stop());
/// cancelled.store(true, Ordering::Relaxed);
/// assert!(control.should_stop());
/// ```
pub trait PlanningControl {
    /// Whether planning should stop now.
    fn should_stop(&self) -> bool;
}

impl<F: Fn() -> bool> PlanningControl for F {
    fn should_stop(&self) -> bool {
        self()
    }
}

/// The control of a request that runs to completion.
///
/// ```
/// use helix_planner::context::{PlanningControl, Unstoppable};
///
/// assert!(!Unstoppable.should_stop());
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Unstoppable;

impl PlanningControl for Unstoppable {
    fn should_stop(&self) -> bool {
        false
    }
}
