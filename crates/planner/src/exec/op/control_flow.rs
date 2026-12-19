use std::num::NonZeroUsize;

use serde::{Deserialize, Serialize};

use crate::exec::{self, ExecutableSubplan};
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
/// [`RepeatBodyShape::PerElement`]. A row's key is its element and, for an
/// edge, the last node on its path: a both-direction expansion from an edge
/// (`other_n()`) leaves by the endpoint the path did not arrive from, so two
/// rows on one edge are interchangeable only when they arrived from the same
/// node. The executor may then drop any body row whose key it has already
/// kept, and the consumer sees exactly the rows, in exactly the order, it
/// sees with [`ExecRepeatFrontier::Walks`]:
///
/// - With [`ir::RepeatEmitPlan::None`] the result is the last level, so a
///   row is dropped only when its key is already in the same level.
/// - With any other emit the result is the union of levels, so a row is
///   dropped when its key is in any earlier body output (not the input,
///   whose rows were never checked against `until`). On a graph with cycles
///   the levels then run out instead of revisiting elements up to
///   `max_depth`.
///
/// Rows with one key are interchangeable for a per-element body: the first
/// such row of a level has the first parent of the level, so dropping
/// the later ones keeps the first row of every element in every later
/// level, with its path, bindings and sack.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecRepeatFrontier {
    /// Keep every row: one per walk.
    Walks,
    /// Keep only the first row of each key, as described above.
    FirstPerElement,
}

/// How a repeat body maps a frontier to the next level.
///
/// ```
/// use helix_planner::exec::RepeatBodyShape;
///
/// // Every per-element body is also row-wise.
/// assert!(RepeatBodyShape::PerElement.row_wise());
/// assert!(RepeatBodyShape::RowWise.row_wise());
/// assert!(!RepeatBodyShape::Frontier.row_wise());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepeatBodyShape {
    /// The body may read the frontier as a whole (a limit, order, count or
    /// aggregate), read other variables, or have effects.
    Frontier,
    /// The body is one chain from the frontier through operators that each
    /// map one row at a time, so the level's output is the concatenation of
    /// its rows' outputs, in frontier order: the body can run over any split
    /// of a level into consecutive batches. A row's output may depend on its
    /// path, bindings or sack.
    RowWise,
    /// A row-wise chain through at least one expansion and only element
    /// filters, so a row's output also depends only on its current element.
    PerElement,
}

impl RepeatBodyShape {
    /// Whether the body maps rows one at a time.
    pub const fn row_wise(self) -> bool {
        match self {
            Self::RowWise | Self::PerElement => true,
            Self::Frontier => false,
        }
    }

    /// Classify a repeat body.
    ///
    /// The body must be a single chain whose leaf injects
    /// [`ExecRepeatPlan::CONTEXT_VARIABLE`] and whose every other step maps
    /// one row at a time: an expansion, an element filter
    /// ([`exec::ExecOp::Filter`], [`exec::ExecOp::Grep`],
    /// [`exec::ExecOp::IndexMembership`]), [`exec::ExecOp::Noop`], a
    /// path or sack operator, or a binding written to the row.
    ///
    /// The chain is per-element when it holds no path, sack or binding
    /// operator and at least one expansion. Predicates read only element
    /// properties, parameters and the statement clock, and an expansion
    /// resets the row's virtual properties, so the expansion makes rows on
    /// one element interchangeable: before it, a filter could read virtual
    /// properties the frontier rows of one element hold differently.
    ///
    /// ```
    /// use helix_planner::exec::{self, RepeatBodyShape};
    /// use helix_planner::{cost, ir, properties};
    ///
    /// let step = |id: usize, dependencies: &[usize], op: exec::ExecOp| exec::ExecStep {
    ///     id: exec::ExecStepId::new(id).unwrap(),
    ///     dependencies: dependencies
    ///         .iter()
    ///         .map(|id| exec::ExecStepId::new(*id).unwrap())
    ///         .collect(),
    ///     output: ir::BatchOutputPlan::Discard,
    ///     semantic_return_shape: None,
    ///     condition: exec::ExecCondition::Always,
    ///     op,
    ///     schedule: exec::ExecSchedule::Pipeline,
    ///     delivered: properties::DeliveredProperties::default(),
    ///     cost: cost::CostVector::ZERO,
    /// };
    /// let body = |last: exec::ExecOp| {
    ///     let context = exec::ExecOp::Variable {
    ///         op: exec::ExecVariableOp::SourceInject {
    ///             variable: ir::NonEmptyString::new(exec::ExecRepeatPlan::CONTEXT_VARIABLE)
    ///                 .unwrap(),
    ///         },
    ///     };
    ///     let steps = vec![step(1, &[], context), step(2, &[1], last)];
    ///     let root = exec::ExecStepId::new(2).unwrap();
    ///     exec::ExecutableSubplan::new(ir::AtLeast::try_from_vec(steps).unwrap(), root).unwrap()
    /// };
    /// let out = exec::ExecOp::Expand {
    ///     plan: ir::ExpandPlan {
    ///         direction: ir::ExpandDirection::Out,
    ///         output: ir::ExpandOutput::Nodes,
    ///         label: ir::ExpandLabelPlan::Any,
    ///     },
    /// };
    /// let limit = exec::ExecOp::Limit {
    ///     count: ir::StreamBoundPlan::Literal(3),
    /// };
    ///
    /// // `repeat(out())`: each row maps alone.
    /// assert_eq!(RepeatBodyShape::of(&body(out)), RepeatBodyShape::PerElement);
    /// // `repeat(limit(3))`: the body reads the level as a whole.
    /// assert_eq!(RepeatBodyShape::of(&body(limit)), RepeatBodyShape::Frontier);
    /// ```
    pub fn of(body: &ExecutableSubplan) -> Self {
        // A loop rather than an iterator: each step's input is found by the
        // step before it, and the walk ends at the first step that is not an
        // element-wise operator.
        let step = |id| body.steps().iter().find(|step| step.id == id);
        let mut id = body.root();
        let mut chain = 0usize;
        let mut expands = false;
        let mut row_state = false;
        loop {
            let Some(step) = step(id) else {
                return Self::Frontier;
            };
            chain += 1;
            if !matches!(step.condition, exec::ExecCondition::Always)
                || !matches!(step.output, ir::BatchOutputPlan::Discard)
            {
                return Self::Frontier;
            }
            match (&step.op, step.dependencies.as_slice()) {
                (
                    exec::ExecOp::Variable {
                        op: exec::ExecVariableOp::SourceInject { variable },
                    },
                    [],
                ) if variable.as_ref() == ExecRepeatPlan::CONTEXT_VARIABLE => break,
                (exec::ExecOp::Expand { .. }, [input]) => {
                    expands = true;
                    id = *input;
                }
                (
                    exec::ExecOp::Filter { .. }
                    | exec::ExecOp::Grep { .. }
                    | exec::ExecOp::IndexMembership { .. }
                    | exec::ExecOp::Noop,
                    [input],
                ) => id = *input,
                (
                    exec::ExecOp::Reserved {
                        op:
                            ir::ReservedOp::Path
                            | ir::ReservedOp::SimplePath
                            | ir::ReservedOp::WithSack(_)
                            | ir::ReservedOp::SackSet(_)
                            | ir::ReservedOp::SackAdd(_)
                            | ir::ReservedOp::SackGet,
                    }
                    | exec::ExecOp::Variable {
                        op: exec::ExecVariableOp::Stream(ir::StreamVariableOp::Bind(_)),
                    },
                    [input],
                ) => {
                    row_state = true;
                    id = *input;
                }
                _ => return Self::Frontier,
            }
        }
        match (chain == body.steps().len(), expands && !row_state) {
            (false, _) => Self::Frontier,
            (true, true) => Self::PerElement,
            (true, false) => Self::RowWise,
        }
    }
}

#[cfg(test)]
mod tests {
    use helix_ast::expr::Predicate;
    use helix_ast::traversal::Order;
    use helix_ast::value::PropertyValue;

    use super::*;
    use crate::exec::{
        ExecCondition, ExecMergeMode, ExecNodeIndexMembershipPlan, ExecNodeMembershipSet, ExecOp,
        ExecSchedule, ExecStep, ExecStepId, ExecVariableOp,
    };
    use crate::{catalog, cost, properties};

    fn name(value: &str) -> ir::NonEmptyString {
        ir::NonEmptyString::new(value).unwrap()
    }

    fn id(value: usize) -> ExecStepId {
        ExecStepId::new(value).unwrap()
    }

    fn step(value: usize, dependencies: Vec<usize>, op: ExecOp) -> ExecStep {
        ExecStep {
            id: id(value),
            dependencies: dependencies.into_iter().map(id).collect(),
            output: ir::BatchOutputPlan::Discard,
            semantic_return_shape: None,
            condition: ExecCondition::Always,
            op,
            schedule: ExecSchedule::Pipeline,
            delivered: properties::DeliveredProperties::default(),
            cost: cost::CostVector::ZERO,
        }
    }

    /// Shape of a body whose steps are rooted at the last one.
    fn shape(steps: Vec<ExecStep>) -> RepeatBodyShape {
        let root = steps.last().expect("a body has a step").id;
        let body = ExecutableSubplan::new(ir::AtLeast::try_from_vec(steps).unwrap(), root).unwrap();
        RepeatBodyShape::of(&body)
    }

    /// Steps `1..=ops.len()`, each reading the one before it.
    fn chain_steps(ops: Vec<ExecOp>) -> Vec<ExecStep> {
        ops.into_iter()
            .enumerate()
            .map(|(index, op)| {
                let dependencies = if index == 0 { Vec::new() } else { vec![index] };
                step(index + 1, dependencies, op)
            })
            .collect()
    }

    fn chain(ops: Vec<ExecOp>) -> RepeatBodyShape {
        shape(chain_steps(ops))
    }

    fn inject(variable: &str) -> ExecOp {
        ExecOp::Variable {
            op: ExecVariableOp::SourceInject {
                variable: name(variable),
            },
        }
    }

    fn context() -> ExecOp {
        inject(ExecRepeatPlan::CONTEXT_VARIABLE)
    }

    fn expand() -> ExecOp {
        ExecOp::Expand {
            plan: ir::ExpandPlan {
                direction: ir::ExpandDirection::Out,
                output: ir::ExpandOutput::Nodes,
                label: ir::ExpandLabelPlan::Any,
            },
        }
    }

    fn filter() -> ExecOp {
        ExecOp::Filter {
            predicate: ir::PredicatePlan::new(Predicate::eq("active", true)).unwrap(),
        }
    }

    fn grep() -> ExecOp {
        ExecOp::Grep {
            plan: Box::new(ir::GrepPlan {
                element: catalog::ElementKind::Node,
                label: name("Doc"),
                property: name("text"),
                pattern: ir::GrepPatternPlan {
                    kind: ir::GrepPatternKind::Literal,
                    text: ir::GrepPatternText::Text("needle".to_string()),
                    case_insensitive: false,
                },
            }),
        }
    }

    fn membership() -> ExecOp {
        ExecOp::IndexMembership {
            plan: Box::new(ExecNodeIndexMembershipPlan {
                set: ExecNodeMembershipSet::Labels(ir::AtLeast::from_one(name("User"))),
                predicate: ir::PredicatePlan::new(Predicate::eq("$label", "User")).unwrap(),
                residual: None,
            }),
        }
    }

    #[test]
    fn context_then_expansion_is_per_element() {
        assert_eq!(
            chain(vec![context(), expand()]),
            RepeatBodyShape::PerElement
        );
        assert_eq!(
            chain(vec![context(), expand(), expand()]),
            RepeatBodyShape::PerElement
        );
    }

    #[test]
    fn expansion_with_element_filters_is_per_element() {
        assert_eq!(
            chain(vec![
                context(),
                expand(),
                filter(),
                grep(),
                membership(),
                ExecOp::Noop,
            ]),
            RepeatBodyShape::PerElement
        );
    }

    #[test]
    fn bodies_without_an_expansion_are_row_wise() {
        assert_eq!(chain(vec![context()]), RepeatBodyShape::RowWise);
        assert_eq!(chain(vec![context(), filter()]), RepeatBodyShape::RowWise);
        assert_eq!(
            chain(vec![
                context(),
                filter(),
                grep(),
                membership(),
                ExecOp::Noop
            ]),
            RepeatBodyShape::RowWise
        );
    }

    #[test]
    fn path_sack_and_binding_operators_are_row_wise() {
        let ops = [
            ExecOp::Reserved {
                op: ir::ReservedOp::Path,
            },
            ExecOp::Reserved {
                op: ir::ReservedOp::SimplePath,
            },
            ExecOp::Reserved {
                op: ir::ReservedOp::WithSack(PropertyValue::I64(0)),
            },
            ExecOp::Reserved {
                op: ir::ReservedOp::SackSet(name("weight")),
            },
            ExecOp::Reserved {
                op: ir::ReservedOp::SackAdd(name("weight")),
            },
            ExecOp::Reserved {
                op: ir::ReservedOp::SackGet,
            },
            ExecOp::Variable {
                op: ExecVariableOp::Stream(ir::StreamVariableOp::Bind(name("seen"))),
            },
        ];
        for op in ops {
            assert_eq!(
                chain(vec![context(), expand(), op.clone()]),
                RepeatBodyShape::RowWise,
                "after the expansion: {op:?}"
            );
            assert_eq!(
                chain(vec![context(), op.clone(), expand()]),
                RepeatBodyShape::RowWise,
                "before the expansion: {op:?}"
            );
        }
    }

    #[test]
    fn bodies_not_rooted_at_the_context_read_the_frontier() {
        assert_eq!(
            chain(vec![inject("other"), expand()]),
            RepeatBodyShape::Frontier
        );
        // A context injection must be the leaf of the chain.
        assert_eq!(
            chain(vec![context(), context(), expand()]),
            RepeatBodyShape::Frontier
        );
        // The chain must start at a context injection, not at any other leaf.
        assert_eq!(chain(vec![expand()]), RepeatBodyShape::Frontier);
    }

    #[test]
    fn frontier_wide_or_variable_operators_read_the_frontier() {
        let order = ir::OrderPlan::ExplicitSort(
            ir::OrderKeys::new(ir::AtLeast::from_one(ir::OrderKey {
                property: name("username"),
                order: Order::Asc,
            }))
            .unwrap(),
        );
        let ops = [
            ExecOp::Limit {
                count: ir::StreamBoundPlan::Literal(2),
            },
            ExecOp::Skip {
                count: ir::StreamBoundPlan::Literal(2),
            },
            ExecOp::Distinct,
            ExecOp::Order { plan: order },
            ExecOp::Reserved {
                op: ir::ReservedOp::Fold,
            },
            ExecOp::Variable {
                op: ExecVariableOp::Stream(ir::StreamVariableOp::Select(name("seen"))),
            },
            ExecOp::Variable {
                op: ExecVariableOp::Stream(ir::StreamVariableOp::Within(name("seen"))),
            },
            ExecOp::Variable {
                op: ExecVariableOp::Stream(ir::StreamVariableOp::As(name("seen"))),
            },
            ExecOp::Variable {
                op: ExecVariableOp::Stream(ir::StreamVariableOp::Store(name("seen"))),
            },
        ];
        for op in ops {
            assert_eq!(
                chain(vec![context(), expand(), op.clone()]),
                RepeatBodyShape::Frontier,
                "after the expansion: {op:?}"
            );
            assert_eq!(
                chain(vec![context(), op.clone(), expand()]),
                RepeatBodyShape::Frontier,
                "before the expansion: {op:?}"
            );
        }
    }

    #[test]
    fn conditional_steps_read_the_frontier() {
        let conditions = [
            ExecCondition::Variable(ir::BatchVariableConditionPlan::VarNotEmpty(name("seen"))),
            ExecCondition::PreviousStepNotEmpty { dependency: id(1) },
        ];
        for condition in conditions {
            for position in [1, 2] {
                let mut steps = chain_steps(vec![context(), expand(), filter()]);
                steps[position].condition = condition.clone();
                assert_eq!(
                    shape(steps),
                    RepeatBodyShape::Frontier,
                    "step {position}: {condition:?}"
                );
            }
        }
        // The context leaf itself must run unconditionally too.
        let mut steps = chain_steps(vec![context(), expand()]);
        steps[0].condition =
            ExecCondition::Variable(ir::BatchVariableConditionPlan::VarNotEmpty(name("seen")));
        assert_eq!(shape(steps), RepeatBodyShape::Frontier);
    }

    #[test]
    fn steps_that_bind_outputs_read_the_frontier() {
        for position in [0, 1, 2] {
            let mut steps = chain_steps(vec![context(), expand(), filter()]);
            steps[position].output = ir::BatchOutputPlan::Bind(name("seen"));
            assert_eq!(shape(steps), RepeatBodyShape::Frontier, "step {position}");
        }
    }

    #[test]
    fn steps_with_two_inputs_read_the_frontier() {
        // Two context reads merged before the expansion.
        assert_eq!(
            shape(vec![
                step(1, vec![], context()),
                step(2, vec![], context()),
                step(
                    3,
                    vec![1, 2],
                    ExecOp::Merge {
                        mode: ExecMergeMode::Concat,
                    }
                ),
                step(4, vec![3], expand()),
            ]),
            RepeatBodyShape::Frontier
        );
        // An expansion or filter that reads two steps is not one chain.
        for op in [expand(), filter()] {
            assert_eq!(
                shape(vec![
                    step(1, vec![], context()),
                    step(2, vec![1], expand()),
                    step(3, vec![1, 2], op.clone()),
                ]),
                RepeatBodyShape::Frontier,
                "{op:?}"
            );
        }
    }
}
