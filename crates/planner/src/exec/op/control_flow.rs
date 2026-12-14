use std::num::NonZeroUsize;

use serde::{Deserialize, Serialize};

use crate::exec::{ExecCondition, ExecOp, ExecVariableOp, ExecutableSubplan};
use crate::ir;

/// Native executable branch plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecBranchPlan {
    /// Run all branch plans and union their outputs.
    Union(ir::AtLeast<ExecutableSubplan, 2>),
    /// Run the branch only for rows satisfying the condition.
    Choose {
        /// Branch condition.
        condition: ir::PredicatePlan,
        /// Then plan.
        then_plan: Box<ExecutableSubplan>,
    },
    /// Run one of two branch plans by condition.
    ChooseElse {
        /// Branch condition.
        condition: ir::PredicatePlan,
        /// Then plan.
        then_plan: Box<ExecutableSubplan>,
        /// Else plan.
        else_plan: Box<ExecutableSubplan>,
    },
    /// Run branch plans until one produces output.
    Coalesce(ir::AtLeast<ExecutableSubplan, 1>),
    /// Run an optional branch plan.
    Optional(Box<ExecutableSubplan>),
}

/// Native executable repeat plan with a validated body subplan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExecRepeatPlan {
    /// Body executed per iteration.
    pub body: Box<ExecutableSubplan>,
    /// Early stop condition.
    pub stop: ir::RepeatStopPlan,
    /// Emit behavior.
    pub emit: ir::RepeatEmitPlan,
    /// Positive maximum depth.
    pub max_depth: NonZeroUsize,
    /// Which body rows the next level keeps.
    pub frontier: ExecRepeatFrontier,
}

impl ExecRepeatPlan {
    /// Variable the body reads the current frontier from.
    pub const CONTEXT_VARIABLE: &'static str = "$context";
}

/// Which rows of each body output a repeat keeps.
///
/// Contract for [`ExecRepeatFrontier::FirstPerElement`]: the consumer keeps
/// only the first row of each current element (or only asks whether a row
/// exists), and [`RepeatBodyShape::of`] classifies the body as
/// [`RepeatBodyShape::PerElement`]. The executor may then drop any body row
/// whose element it has already kept, and the consumer sees exactly the
/// rows, in exactly the order, it sees with [`ExecRepeatFrontier::Walks`]:
///
/// - With [`ir::RepeatEmitPlan::None`] the result is the last level, so a
///   row is dropped only when its element is already in the same level.
/// - With any other emit the result is the union of levels, so a row is
///   dropped when its element is in any earlier body output (not the input,
///   whose rows were never checked against `until`). On a graph with cycles
///   the levels then run out instead of revisiting elements up to
///   `max_depth`.
///
/// Rows on one element are interchangeable for a per-element body: the
/// first such row of a level has the first parent of the level, so dropping
/// the later ones keeps the first row of every element in every later
/// level, with its path, bindings and sack.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecRepeatFrontier {
    /// Keep every row: one per walk.
    Walks,
    /// Keep only the first row of each element, as described above.
    FirstPerElement,
}

/// How a repeat body maps a frontier to the next level.
///
/// ```
/// use helix_planner::exec::RepeatBodyShape;
///
/// assert_ne!(RepeatBodyShape::PerElement, RepeatBodyShape::Frontier);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepeatBodyShape {
    /// The body may read the frontier as a whole (a limit, order, count or
    /// aggregate), read row state, or have effects.
    Frontier,
    /// The body is one chain from the frontier through at least one
    /// expansion and only element filters, so a row's output depends only on
    /// its current element and the level's output is the concatenation of its
    /// rows' outputs, in frontier order.
    PerElement,
}

impl RepeatBodyShape {
    /// Classify a repeat body.
    ///
    /// The body must be a single chain whose leaf injects
    /// [`ExecRepeatPlan::CONTEXT_VARIABLE`] and whose every other step is an
    /// expansion or a filter that reads only the element: [`ExecOp::Expand`],
    /// [`ExecOp::Filter`], [`ExecOp::Grep`], [`ExecOp::IndexMembership`] or
    /// [`ExecOp::Noop`]. Predicates read only element properties, parameters
    /// and the statement clock, and an expansion resets the row's virtual
    /// properties, so the chain needs one expansion to make rows on one
    /// element interchangeable: before it, a filter could read virtual
    /// properties the frontier rows of one element hold differently.
    pub fn of(body: &ExecutableSubplan) -> Self {
        let step = |id| body.steps().iter().find(|step| step.id == id);
        let mut id = body.root();
        let mut chain = 0usize;
        let mut expands = false;
        loop {
            let Some(step) = step(id) else {
                return Self::Frontier;
            };
            chain += 1;
            if !matches!(step.condition, ExecCondition::Always)
                || !matches!(step.output, ir::BatchOutputPlan::Discard)
            {
                return Self::Frontier;
            }
            match (&step.op, step.dependencies.as_slice()) {
                (
                    ExecOp::Variable {
                        op: ExecVariableOp::SourceInject { variable },
                    },
                    [],
                ) if variable.as_ref() == ExecRepeatPlan::CONTEXT_VARIABLE => break,
                (ExecOp::Expand { .. }, [input]) => {
                    expands = true;
                    id = *input;
                }
                (
                    ExecOp::Filter { .. }
                    | ExecOp::Grep { .. }
                    | ExecOp::IndexMembership { .. }
                    | ExecOp::Noop,
                    [input],
                ) => id = *input,
                _ => return Self::Frontier,
            }
        }
        if expands && chain == body.steps().len() {
            Self::PerElement
        } else {
            Self::Frontier
        }
    }
}
