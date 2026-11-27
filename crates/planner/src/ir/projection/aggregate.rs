//! Aggregate terminal payload contracts.

use helix_ast::traversal::{AggregateFunction, FoldFn, FoldLimits, Top};
use serde::{Deserialize, Serialize};

use super::super::{AtLeast, ExprPlan, NonEmptyString};
use super::BindingTargetPlan;

/// Aggregate plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AggregatePlan {
    /// Group by property.
    Group(NonEmptyString),
    /// Group count by property.
    GroupCount(NonEmptyString),
    /// Aggregate by function/property.
    AggregateBy {
        /// Function.
        function: AggregateFunction,
        /// Property.
        property: NonEmptyString,
    },
    /// Streaming multi-function fold.
    Fold(FoldPlan),
}

/// What a fold groups rows by.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FoldGroupKey {
    /// A property of the current element.
    ElementProp(NonEmptyString),
    /// A property of a row-local binding.
    BindingProp {
        /// Binding name.
        binding: NonEmptyString,
        /// Property or virtual field.
        prop: NonEmptyString,
    },
    /// The current element's id.
    ElementId,
    /// An expression evaluated against the current element.
    Expr(ExprPlan),
}

/// The value a fold accumulates for each row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FoldMeasure {
    /// A property of the current element.
    Prop(NonEmptyString),
    /// A property of a row-local binding.
    BindingProp {
        /// Binding name.
        binding: NonEmptyString,
        /// Property or virtual field.
        prop: NonEmptyString,
    },
    /// An expression evaluated against the current element.
    Expr(ExprPlan),
    /// The id of an element, counted once per group.
    Distinct {
        /// The current element or a named binding.
        at: BindingTargetPlan,
    },
}

/// Invalid fold payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoldPlanError {
    /// `top.by` does not index the fold's functions.
    TopByOutOfRange {
        /// Requested index.
        by: u8,
        /// Number of functions.
        functions: usize,
    },
    /// `top.limit` is zero.
    TopLimitZero,
    /// A limit is zero, so the fold could never hold a group.
    LimitZero,
}

/// Validated streaming fold.
///
/// ```
/// use helix_ast::traversal::{FoldFn, FoldLimits, Top};
/// use helix_planner::ir::{
///     AtLeast, FoldGroupKey, FoldMeasure, FoldPlan, FoldPlanError, NonEmptyString,
/// };
///
/// let name = |text| NonEmptyString::new(text).unwrap();
/// let fold = |top| {
///     FoldPlan::new(
///         Some(FoldGroupKey::ElementProp(name("status"))),
///         FoldMeasure::Prop(name("amount")),
///         AtLeast::<_, 1>::from_one(FoldFn::Sum),
///         Vec::new(),
///         top,
///         FoldLimits::default(),
///     )
/// };
/// assert!(fold(Some(Top { by: 0, desc: true, limit: 3 })).is_ok());
/// assert_eq!(
///     fold(Some(Top { by: 1, desc: true, limit: 3 })).unwrap_err(),
///     FoldPlanError::TopByOutOfRange { by: 1, functions: 1 }
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct FoldPlan {
    group: Option<FoldGroupKey>,
    measure: FoldMeasure,
    functions: AtLeast<FoldFn, 1>,
    distinct_on: Vec<NonEmptyString>,
    top: Option<Top>,
    limits: FoldLimits,
}

impl FoldPlan {
    /// Build a fold, rejecting a top-k that cannot rank its functions and
    /// limits that could never admit a group.
    pub fn new(
        group: Option<FoldGroupKey>,
        measure: FoldMeasure,
        functions: AtLeast<FoldFn, 1>,
        distinct_on: Vec<NonEmptyString>,
        top: Option<Top>,
        limits: FoldLimits,
    ) -> Result<Self, FoldPlanError> {
        if let Some(top) = top {
            if usize::from(top.by) >= functions.as_ref().len() {
                return Err(FoldPlanError::TopByOutOfRange {
                    by: top.by,
                    functions: functions.as_ref().len(),
                });
            }
            if top.limit == 0 {
                return Err(FoldPlanError::TopLimitZero);
            }
        }
        if limits.max_groups == 0 || limits.max_distinct == 0 || limits.max_bytes == 0 {
            return Err(FoldPlanError::LimitZero);
        }
        Ok(Self {
            group,
            measure,
            functions,
            distinct_on,
            top,
            limits,
        })
    }

    /// Group key, or `None` for one ungrouped total.
    pub fn group(&self) -> Option<&FoldGroupKey> {
        self.group.as_ref()
    }

    /// Folded value.
    pub fn measure(&self) -> &FoldMeasure {
        &self.measure
    }

    /// Functions, in output order.
    pub fn functions(&self) -> &[FoldFn] {
        self.functions.as_ref()
    }

    /// Bindings whose elements deduplicate rows within a group.
    pub fn distinct_on(&self) -> &[NonEmptyString] {
        &self.distinct_on
    }

    /// Top-k cut.
    pub fn top(&self) -> Option<Top> {
        self.top
    }

    /// Resource bounds.
    pub fn limits(&self) -> FoldLimits {
        self.limits
    }
}

#[derive(Deserialize)]
struct RawFoldPlan {
    group: Option<FoldGroupKey>,
    measure: FoldMeasure,
    functions: AtLeast<FoldFn, 1>,
    distinct_on: Vec<NonEmptyString>,
    top: Option<Top>,
    limits: FoldLimits,
}

impl<'de> Deserialize<'de> for FoldPlan {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = RawFoldPlan::deserialize(deserializer)?;
        Self::new(
            raw.group,
            raw.measure,
            raw.functions,
            raw.distinct_on,
            raw.top,
            raw.limits,
        )
        .map_err(|error| serde::de::Error::custom(format!("invalid fold plan: {error:?}")))
    }
}
