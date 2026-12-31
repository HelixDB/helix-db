//! Hybrid search plans: reciprocal rank fusion of one vector and one BM25
//! search over one label and tenant.
//!
//! [`HybridSearchPlan::new`] is the only way to build a plan, and plan
//! deserialization runs it again, so every plan satisfies its contract:
//!
//! - each literal arm `k` is at most [`ir::MAX_SEARCH_RESULT_COUNT`];
//! - a literal `limit` is at most what the arms can return, counting
//!   [`ir::MAX_SEARCH_RESULT_COUNT`] for an arm whose `k` is an expression;
//! - both arms use the same tenant plan (property and value).
//!
//! Runtime expressions are validated again by the executor once evaluated.

use helix_ast::hybrid::RrfK;
use serde::{Deserialize, Serialize};

use crate::{catalog, ir};

/// Row annotation holding a hybrid search row's fused score.
pub const RRF_SCORE_PROPERTY: &str = "$rrf_score";

/// The vector arm of a hybrid search.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HybridVectorArmPlan {
    /// Vector property the arm ranks.
    pub property: ir::NonEmptyString,
    /// Vector index execution metadata.
    pub index: ir::SearchIndexPlan,
    /// Query vector.
    pub query_vector: ir::VectorQueryInputPlan,
    /// How many results the arm ranks.
    pub k: ir::SearchLimitPlan,
}

/// The BM25 arm of a hybrid search.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HybridTextArmPlan {
    /// Text property the arm ranks.
    pub property: ir::NonEmptyString,
    /// Text index execution metadata.
    pub index: ir::SearchIndexPlan,
    /// Query text.
    pub query_text: ir::TextQueryInputPlan,
    /// How many results the arm ranks.
    pub k: ir::SearchLimitPlan,
}

/// One ranked list of a hybrid search, in fusion order. The executor
/// dispatches on this alone. See [`HybridSearchPlan::arms`] for an example.
#[derive(Debug, Clone, Copy)]
pub enum RankArmRef<'a> {
    /// The vector arm.
    Vector(&'a HybridVectorArmPlan),
    /// The BM25 arm.
    Text(&'a HybridTextArmPlan),
}

impl<'a> RankArmRef<'a> {
    /// The arm's search index kind.
    pub const fn kind(self) -> catalog::SearchIndexKind {
        match self {
            Self::Vector(_) => catalog::SearchIndexKind::Vector,
            Self::Text(_) => catalog::SearchIndexKind::Text,
        }
    }

    /// How many results the arm ranks.
    pub const fn k(self) -> &'a ir::SearchLimitPlan {
        match self {
            Self::Vector(arm) => &arm.k,
            Self::Text(arm) => &arm.k,
        }
    }

    /// Most results the arm can return: its literal `k`, or
    /// [`ir::MAX_SEARCH_RESULT_COUNT`] for an expression `k`.
    pub const fn result_ceiling(self) -> usize {
        match self.k() {
            ir::SearchLimitPlan::Literal(k) => k.get(),
            ir::SearchLimitPlan::Expr(_) => ir::MAX_SEARCH_RESULT_COUNT,
        }
    }
}

/// Reciprocal rank fusion of exactly one vector and one BM25 search over one
/// label and tenant.
///
/// Rows are scored `Σ 1 / (rrf_k + rank)` over the arms that found them, with
/// 1-based ranks summed in [`Self::arms`] order, then ordered by that score
/// descending and ID ascending, and truncated to `limit`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "HybridSearchPlanParts")]
pub struct HybridSearchPlan {
    label: ir::NonEmptyString,
    vector: HybridVectorArmPlan,
    text: HybridTextArmPlan,
    rrf_k: RrfK,
    limit: ir::SearchLimitPlan,
}

/// Unvalidated wire shape of [`HybridSearchPlan`]; deserialization validates it
/// through [`HybridSearchPlan::new`].
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HybridSearchPlanParts {
    label: ir::NonEmptyString,
    vector: HybridVectorArmPlan,
    text: HybridTextArmPlan,
    rrf_k: RrfK,
    limit: ir::SearchLimitPlan,
}

impl TryFrom<HybridSearchPlanParts> for HybridSearchPlan {
    type Error = HybridSearchPlanError;

    fn try_from(parts: HybridSearchPlanParts) -> Result<Self, Self::Error> {
        Self::new(
            parts.label,
            parts.vector,
            parts.text,
            parts.rrf_k,
            parts.limit,
        )
    }
}

impl HybridSearchPlan {
    /// Validate a hybrid search plan.
    ///
    /// Checks run in this order: the vector `k`, the text `k`, the tenant
    /// plans, then the `limit`. A zero or non-integer `limit` cannot reach
    /// this constructor: [`ir::SearchLimitPlan`] already rejects it, and the
    /// planning builder reports it as [`HybridSearchPlanError::NonPositiveLimit`]
    /// or [`HybridSearchPlanError::LimitExpression`].
    ///
    /// ```
    /// use std::num::NonZeroUsize;
    ///
    /// use helix_ast::expr::Expr;
    /// use helix_ast::hybrid::RrfK;
    /// use helix_ast::value::{PropertyInput, PropertyValue};
    /// use helix_planner::catalog::SearchIndexKind;
    /// use helix_planner::ir::{
    ///     HybridSearchPlan, HybridSearchPlanError, HybridTenantScope, HybridTextArmPlan,
    ///     HybridVectorArmPlan, NonEmptyString, PropertyInputPlan, SearchIndexPlan,
    ///     SearchLimitExprPlan, SearchLimitPlan, SearchTenantPlan, SearchTenantValuePlan,
    ///     TextQueryInputPlan, VectorQueryInputPlan,
    /// };
    ///
    /// let name = |value: &str| NonEmptyString::new(value).unwrap();
    /// let count = |value: usize| SearchLimitPlan::Literal(NonZeroUsize::new(value).unwrap());
    /// let index = |id: &str, tenant: SearchTenantPlan| SearchIndexPlan { index_id: name(id), tenant };
    /// let vector = |k: SearchLimitPlan, tenant: SearchTenantPlan| HybridVectorArmPlan {
    ///     property: name("embedding"),
    ///     index: index("doc_embedding", tenant),
    ///     query_vector: VectorQueryInputPlan::new(PropertyInput::from(PropertyValue::F32Array(
    ///         vec![1.0, 0.0],
    ///     )))
    ///     .unwrap(),
    ///     k,
    /// };
    /// let text = |k: SearchLimitPlan, tenant: SearchTenantPlan| HybridTextArmPlan {
    ///     property: name("body"),
    ///     index: index("doc_body", tenant),
    ///     query_text: TextQueryInputPlan::new(PropertyInput::from("graph")).unwrap(),
    ///     k,
    /// };
    /// let plan = |vector, text, limit| {
    ///     HybridSearchPlan::new(name("Doc"), vector, text, RrfK::DEFAULT, limit)
    /// };
    /// let unscoped = || SearchTenantPlan::Unscoped;
    ///
    /// let fused = plan(vector(count(50), unscoped()), text(count(50), unscoped()), count(10))
    ///     .unwrap();
    /// assert_eq!(fused.hard_upper_bound(), Some(10));
    ///
    /// // Each literal arm `k` is at most 800.
    /// assert_eq!(
    ///     plan(vector(count(10), unscoped()), text(count(801), unscoped()), count(10)),
    ///     Err(HybridSearchPlanError::ArmCountExceeded { kind: SearchIndexKind::Text, actual: 801 })
    /// );
    ///
    /// // A literal `limit` must fit what the arms can return; an expression `k`
    /// // counts as 800.
    /// assert_eq!(
    ///     plan(vector(count(5), unscoped()), text(count(5), unscoped()), count(11)),
    ///     Err(HybridSearchPlanError::LimitExceedsArms { limit: 11, arms: 10 })
    /// );
    /// let param_k = || SearchLimitPlan::Expr(SearchLimitExprPlan::new(Expr::param("k")).unwrap());
    /// assert_eq!(
    ///     plan(vector(param_k(), unscoped()), text(count(10), unscoped()), count(811)),
    ///     Err(HybridSearchPlanError::LimitExceedsArms { limit: 811, arms: 810 })
    /// );
    ///
    /// // Both arms must use the same tenant property and value. The error
    /// // names each scope, never the tenant value.
    /// let scoped = SearchTenantPlan::ScopedValue {
    ///     property: name("org"),
    ///     value: SearchTenantValuePlan::new(PropertyInputPlan::Value(PropertyValue::from("acme")))
    ///         .unwrap(),
    /// };
    /// assert_eq!(
    ///     plan(vector(count(5), scoped), text(count(5), unscoped()), count(5)),
    ///     Err(HybridSearchPlanError::TenantMismatch {
    ///         vector: HybridTenantScope::ScopedValue { property: name("org") },
    ///         text: HybridTenantScope::Unscoped,
    ///     })
    /// );
    /// ```
    pub fn new(
        label: ir::NonEmptyString,
        vector: HybridVectorArmPlan,
        text: HybridTextArmPlan,
        rrf_k: RrfK,
        limit: ir::SearchLimitPlan,
    ) -> Result<Self, HybridSearchPlanError> {
        [
            (catalog::SearchIndexKind::Vector, &vector.k),
            (catalog::SearchIndexKind::Text, &text.k),
        ]
        .into_iter()
        .try_for_each(|(kind, k)| match k {
            ir::SearchLimitPlan::Literal(k) if k.get() > ir::MAX_SEARCH_RESULT_COUNT => {
                Err(HybridSearchPlanError::ArmCountExceeded {
                    kind,
                    actual: k.get(),
                })
            }
            ir::SearchLimitPlan::Literal(_) | ir::SearchLimitPlan::Expr(_) => Ok(()),
        })?;
        // Whole-plan equality: a NaN literal tenant value (reachable only from
        // a Rust caller, JSON cannot encode one) never equals itself, so such
        // a plan is rejected as mismatched.
        if vector.index.tenant != text.index.tenant {
            return Err(HybridSearchPlanError::TenantMismatch {
                vector: HybridTenantScope::from(&vector.index.tenant),
                text: HybridTenantScope::from(&text.index.tenant),
            });
        }
        let arms =
            RankArmRef::Vector(&vector).result_ceiling() + RankArmRef::Text(&text).result_ceiling();
        match &limit {
            ir::SearchLimitPlan::Literal(limit) if limit.get() > arms => {
                return Err(HybridSearchPlanError::LimitExceedsArms {
                    limit: limit.get(),
                    arms,
                });
            }
            ir::SearchLimitPlan::Literal(_) | ir::SearchLimitPlan::Expr(_) => {}
        }
        Ok(Self {
            label,
            vector,
            text,
            rrf_k,
            limit,
        })
    }

    /// The label both arms search.
    pub fn label(&self) -> &ir::NonEmptyString {
        &self.label
    }

    /// The RRF smoothing constant.
    pub fn rrf_k(&self) -> RrfK {
        self.rrf_k
    }

    /// How many fused rows the step returns at most.
    pub fn limit(&self) -> &ir::SearchLimitPlan {
        &self.limit
    }

    /// The arms in fusion order: vector, then text. Scores are summed in this
    /// order, so equal inputs give bit-identical scores.
    ///
    /// ```
    /// use helix_ast::expr::{Expr, StreamBound};
    /// use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
    /// use helix_planner::catalog::{
    ///     ElementKind, IndexCatalogSnapshot, SearchIndexKey, SearchIndexKind, SearchIndexScope,
    /// };
    /// use helix_planner::{ir, planning};
    ///
    /// let key = |property| SearchIndexKey::try_new(ElementKind::Node, "Doc", property).unwrap();
    /// let indexes = IndexCatalogSnapshot::default()
    ///     .with_vector(key("embedding"), SearchIndexScope::Unscoped)
    ///     .with_text(key("body"), SearchIndexScope::Unscoped);
    /// let vector = HybridVectorArm::new("embedding", vec![1.0, 0.0], 5);
    /// let text = HybridTextArm::with("body", "graph", Expr::param("k"));
    /// let plan = |limit: StreamBound| {
    ///     planning::search::node_hybrid_search(
    ///         &indexes,
    ///         planning::search::HybridSearchAst {
    ///             label: "Doc",
    ///             tenant_value: None,
    ///             vector: &vector,
    ///             text: &text,
    ///             rrf_k: RrfK::DEFAULT,
    ///             limit: &limit,
    ///         },
    ///     )
    ///     .unwrap()
    /// };
    ///
    /// let plan = plan(StreamBound::Literal(10));
    /// let [vector, text] = plan.arms();
    /// assert_eq!(
    ///     (vector.kind(), text.kind()),
    ///     (SearchIndexKind::Vector, SearchIndexKind::Text)
    /// );
    /// assert!(matches!(text.k(), ir::SearchLimitPlan::Expr(_)));
    /// // An expression `k` may rank up to 800 rows.
    /// assert_eq!((vector.result_ceiling(), text.result_ceiling()), (5, 800));
    /// ```
    pub fn arms(&self) -> [RankArmRef<'_>; 2] {
        [
            RankArmRef::Vector(&self.vector),
            RankArmRef::Text(&self.text),
        ]
    }

    /// The order hybrid rows are delivered in: `$rrf_score` descending, then
    /// `$id` ascending.
    ///
    /// ```
    /// use helix_ast::traversal::Order;
    /// use helix_planner::ir::{HybridSearchPlan, OrderKey, RRF_SCORE_PROPERTY};
    ///
    /// let order = HybridSearchPlan::output_order();
    /// assert_eq!(order.as_ref()[0].property.as_ref(), RRF_SCORE_PROPERTY);
    /// assert_eq!(order.as_ref()[0].order, Order::Desc);
    /// assert_eq!(order.as_ref()[1], OrderKey::element_id_ascending());
    /// ```
    pub fn output_order() -> ir::OrderKeys {
        ir::OrderKeys::with_ascending_id_ties(ir::OrderKey {
            property: ir::NonEmptyString::from_static(RRF_SCORE_PROPERTY),
            order: helix_ast::traversal::Order::Desc,
        })
    }

    /// `min(limit, k_vector + k_text)` when all three are literals, else
    /// `None`.
    ///
    /// This matches the single searches, whose hard bound is `None` for an
    /// expression `k`. A bound derived from an expression would let window
    /// simplification empty `hybrid(k = $k).skip(2000)` and skip the runtime
    /// validation of `$k` and `$limit`.
    pub fn hard_upper_bound(&self) -> Option<usize> {
        match (&self.limit, &self.vector.k, &self.text.k) {
            (
                ir::SearchLimitPlan::Literal(limit),
                ir::SearchLimitPlan::Literal(vector),
                ir::SearchLimitPlan::Literal(text),
            ) => Some(limit.get().min(vector.get() + text.get())),
            _ => None,
        }
    }

    /// Cost-only row estimate: `min(limit, k_vector + k_text)`, counting
    /// [`ir::MAX_SEARCH_RESULT_COUNT`] for an expression `k` and twice that for
    /// an expression `limit`. Never a cardinality bound.
    ///
    /// ```
    /// # use helix_ast::expr::{Expr, StreamBound};
    /// # use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
    /// # use helix_planner::catalog::{
    /// #     ElementKind, IndexCatalogSnapshot, SearchIndexKey, SearchIndexScope,
    /// # };
    /// # use helix_planner::planning;
    /// #
    /// # let key = |property| SearchIndexKey::try_new(ElementKind::Node, "Doc", property).unwrap();
    /// # let indexes = IndexCatalogSnapshot::default()
    /// #     .with_vector(key("embedding"), SearchIndexScope::Unscoped)
    /// #     .with_text(key("body"), SearchIndexScope::Unscoped);
    /// # let vector = HybridVectorArm::new("embedding", vec![1.0, 0.0], 5);
    /// # let text = HybridTextArm::with("body", "graph", Expr::param("k"));
    /// # let plan = |limit: StreamBound| {
    /// #     planning::search::node_hybrid_search(
    /// #         &indexes,
    /// #         planning::search::HybridSearchAst {
    /// #             label: "Doc",
    /// #             tenant_value: None,
    /// #             vector: &vector,
    /// #             text: &text,
    /// #             rrf_k: RrfK::DEFAULT,
    /// #             limit: &limit,
    /// #         },
    /// #     )
    /// #     .unwrap()
    /// # };
    /// // The vector arm ranks 5 rows, the text arm's expression `k` up to 800.
    /// assert_eq!(plan(StreamBound::Literal(10)).estimated_rows(), 10);
    /// assert_eq!(plan(StreamBound::Expr(Expr::param("limit"))).estimated_rows(), 805);
    /// // Only literal bounds give a hard bound.
    /// assert_eq!(plan(StreamBound::Literal(10)).hard_upper_bound(), None);
    /// ```
    pub fn estimated_rows(&self) -> usize {
        let limit = match &self.limit {
            ir::SearchLimitPlan::Literal(limit) => limit.get(),
            ir::SearchLimitPlan::Expr(_) => 2 * ir::MAX_SEARCH_RESULT_COUNT,
        };
        limit.min(
            self.arms()
                .into_iter()
                .map(RankArmRef::result_ceiling)
                .sum(),
        )
    }
}

/// Downstream hybrid search over the exact current stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestrictedHybridSearchPlan {
    /// Current rows and both indexes contain nodes.
    Nodes(HybridSearchPlan),
    /// Current rows and both indexes contain edges.
    Edges(HybridSearchPlan),
}

impl RestrictedHybridSearchPlan {
    /// The fused search, whichever element kind it ranks.
    ///
    /// ```
    /// use helix_ast::expr::StreamBound;
    /// use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
    /// use helix_planner::catalog::{
    ///     ElementKind, IndexCatalogSnapshot, SearchIndexKey, SearchIndexScope,
    /// };
    /// use helix_planner::{ir, planning};
    ///
    /// let indexes = IndexCatalogSnapshot::default()
    ///     .with_vector(
    ///         SearchIndexKey::try_new(ElementKind::Node, "Doc", "embedding").unwrap(),
    ///         SearchIndexScope::Unscoped,
    ///     )
    ///     .with_text(
    ///         SearchIndexKey::try_new(ElementKind::Node, "Doc", "body").unwrap(),
    ///         SearchIndexScope::Unscoped,
    ///     );
    /// let plan = planning::search::node_hybrid_search(
    ///     &indexes,
    ///     planning::search::HybridSearchAst {
    ///         label: "Doc",
    ///         tenant_value: None,
    ///         vector: &HybridVectorArm::new("embedding", vec![1.0, 0.0], 5),
    ///         text: &HybridTextArm::new("body", "graph", 5),
    ///         rrf_k: RrfK::DEFAULT,
    ///         limit: &StreamBound::Literal(3),
    ///     },
    /// )
    /// .unwrap();
    ///
    /// let within = ir::RestrictedHybridSearchPlan::Nodes(plan.clone());
    /// assert_eq!(within.plan(), &plan);
    /// assert_eq!(within.plan().hard_upper_bound(), Some(3));
    /// ```
    pub const fn plan(&self) -> &HybridSearchPlan {
        match self {
            Self::Nodes(plan) | Self::Edges(plan) => plan,
        }
    }
}

/// Invalid hybrid search plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HybridSearchPlanError {
    /// An arm `k` is above [`ir::MAX_SEARCH_RESULT_COUNT`]: a literal at
    /// planning, or a parameter when the interpreter reads it.
    ArmCountExceeded {
        /// The arm.
        kind: catalog::SearchIndexKind,
        /// Its `k`.
        actual: usize,
    },
    /// A `limit` is above what the arms can return: a literal at planning, or
    /// a parameter when the interpreter reads it.
    LimitExceedsArms {
        /// The limit.
        limit: usize,
        /// Arm `k`s summed. At planning, an expression `k` counts as
        /// [`ir::MAX_SEARCH_RESULT_COUNT`]; when read, each is its value.
        arms: usize,
    },
    /// The `limit` is zero: a literal at planning, or a parameter when the
    /// interpreter reads it.
    NonPositiveLimit,
    /// The `limit` is negative or not an integer: a constant at planning, or a
    /// parameter when the interpreter reads it.
    LimitExpression {
        /// Expected limit shape.
        expected: ir::SearchLimitExpected,
    },
    /// The arms' indexes are scoped by different tenant properties, or only
    /// one is scoped, or they bind different tenant values.
    TenantMismatch {
        /// The vector arm's tenant scope.
        vector: HybridTenantScope,
        /// The text arm's tenant scope.
        text: HybridTenantScope,
    },
}

/// One arm's tenant scope as [`HybridSearchPlanError::TenantMismatch`]
/// reports it: the index's tenant property and whether a tenant value is
/// bound, never the value itself, so client errors never echo a tenant.
///
/// ```
/// use helix_ast::value::PropertyValue;
/// use helix_planner::ir::{
///     HybridTenantScope, NonEmptyString, PropertyInputPlan, SearchTenantPlan,
///     SearchTenantValuePlan,
/// };
///
/// let tenant = SearchTenantPlan::ScopedValue {
///     property: NonEmptyString::new("org").unwrap(),
///     value: SearchTenantValuePlan::new(PropertyInputPlan::Value(PropertyValue::from("acme")))
///         .unwrap(),
/// };
/// assert_eq!(
///     HybridTenantScope::from(&tenant),
///     HybridTenantScope::ScopedValue { property: NonEmptyString::new("org").unwrap() }
/// );
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HybridTenantScope {
    /// The index is not tenant-scoped.
    Unscoped,
    /// The index is scoped by `property`, and no tenant value is bound.
    Scoped {
        /// Tenant property of the index.
        property: ir::NonEmptyString,
    },
    /// The index is scoped by `property`, and a tenant value is bound.
    ScopedValue {
        /// Tenant property of the index.
        property: ir::NonEmptyString,
    },
}

impl From<&ir::SearchTenantPlan> for HybridTenantScope {
    fn from(tenant: &ir::SearchTenantPlan) -> Self {
        match tenant {
            ir::SearchTenantPlan::Unscoped => Self::Unscoped,
            ir::SearchTenantPlan::Scoped { property } => Self::Scoped {
                property: property.clone(),
            },
            ir::SearchTenantPlan::ScopedValue { property, .. } => Self::ScopedValue {
                property: property.clone(),
            },
        }
    }
}

impl std::fmt::Display for HybridSearchPlanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ArmCountExceeded { kind, actual } => write!(
                f,
                "hybrid search {kind} k must be at most {}, got {actual}",
                ir::MAX_SEARCH_RESULT_COUNT
            ),
            Self::LimitExceedsArms { limit, arms } => write!(
                f,
                "hybrid search limit must be at most the {arms} results its arms return, got {limit}"
            ),
            Self::NonPositiveLimit => f.write_str("hybrid search limit must be positive, got 0"),
            Self::LimitExpression { expected } => {
                write!(f, "hybrid search limit must be {expected}")
            }
            Self::TenantMismatch { vector, text } => {
                let scope = |tenant: &HybridTenantScope| match tenant {
                    HybridTenantScope::Unscoped => "not tenant-scoped".to_owned(),
                    HybridTenantScope::Scoped { property } => {
                        format!("scoped by `{property}` without a tenant value")
                    }
                    HybridTenantScope::ScopedValue { property } => {
                        format!("scoped by `{property}` with a tenant value")
                    }
                };
                // Equal scopes differ only in the tenant values they bind.
                match vector == text {
                    true => write!(
                        f,
                        "hybrid search arms must share one tenant scope: both indexes are {}, but the arms bind different tenant values",
                        scope(vector)
                    ),
                    false => write!(
                        f,
                        "hybrid search arms must share one tenant scope: the vector index is {}, the text index is {}",
                        scope(vector),
                        scope(text)
                    ),
                }
            }
        }
    }
}

#[cfg(test)]
impl HybridSearchPlan {
    /// An unscoped plan over `Doc` `embedding` and `body` with these counts.
    ///
    /// # Panics
    ///
    /// Panics when the counts are invalid.
    pub(crate) fn doc_for_tests(
        vector_k: ir::SearchLimitPlan,
        text_k: ir::SearchLimitPlan,
        limit: ir::SearchLimitPlan,
    ) -> Self {
        tests::plan(vector_k, text_k, limit).expect("valid hybrid test plan")
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use helix_ast::expr::Expr;
    use helix_ast::value::{PropertyInput, PropertyValue};

    use super::*;

    fn name(value: &str) -> ir::NonEmptyString {
        ir::NonEmptyString::new(value).unwrap()
    }

    fn count(value: usize) -> ir::SearchLimitPlan {
        ir::SearchLimitPlan::Literal(NonZeroUsize::new(value).unwrap())
    }

    fn param(name: &str) -> ir::SearchLimitPlan {
        ir::SearchLimitPlan::Expr(ir::SearchLimitExprPlan::new(Expr::param(name)).unwrap())
    }

    fn tenant_value(value: &str) -> ir::SearchTenantPlan {
        ir::SearchTenantPlan::ScopedValue {
            property: name("org"),
            value: ir::SearchTenantValuePlan::new(ir::PropertyInputPlan::Value(
                PropertyValue::from(value),
            ))
            .unwrap(),
        }
    }

    fn vector(k: ir::SearchLimitPlan, tenant: ir::SearchTenantPlan) -> HybridVectorArmPlan {
        HybridVectorArmPlan {
            property: name("embedding"),
            index: ir::SearchIndexPlan {
                index_id: name("doc_embedding"),
                tenant,
            },
            query_vector: ir::VectorQueryInputPlan::new(PropertyInput::from(
                PropertyValue::F32Array(vec![1.0, 0.0]),
            ))
            .unwrap(),
            k,
        }
    }

    fn text(k: ir::SearchLimitPlan, tenant: ir::SearchTenantPlan) -> HybridTextArmPlan {
        HybridTextArmPlan {
            property: name("body"),
            index: ir::SearchIndexPlan {
                index_id: name("doc_body"),
                tenant,
            },
            query_text: ir::TextQueryInputPlan::new(PropertyInput::from("graph")).unwrap(),
            k,
        }
    }

    pub(super) fn plan(
        vector_k: ir::SearchLimitPlan,
        text_k: ir::SearchLimitPlan,
        limit: ir::SearchLimitPlan,
    ) -> Result<HybridSearchPlan, HybridSearchPlanError> {
        HybridSearchPlan::new(
            name("Doc"),
            vector(vector_k, ir::SearchTenantPlan::Unscoped),
            text(text_k, ir::SearchTenantPlan::Unscoped),
            RrfK::DEFAULT,
            limit,
        )
    }

    #[test]
    fn accessors_return_the_validated_parts_in_fusion_order() {
        let plan = HybridSearchPlan::new(
            name("Doc"),
            vector(count(3), ir::SearchTenantPlan::Unscoped),
            text(count(4), ir::SearchTenantPlan::Unscoped),
            RrfK::new(10).unwrap(),
            count(5),
        )
        .unwrap();

        assert_eq!(plan.label(), &name("Doc"));
        assert_eq!(plan.rrf_k(), RrfK::new(10).unwrap());
        assert_eq!(plan.limit(), &count(5));
        let [RankArmRef::Vector(first), RankArmRef::Text(second)] = plan.arms() else {
            panic!("arms must be [vector, text]");
        };
        assert_eq!(first, &vector(count(3), ir::SearchTenantPlan::Unscoped));
        assert_eq!(second, &text(count(4), ir::SearchTenantPlan::Unscoped));
    }

    #[test]
    fn arm_refs_expose_kind_count_and_result_ceiling() {
        let plan = plan(count(3), param("k"), count(5)).unwrap();
        let [vector, text] = plan.arms();
        assert_eq!(vector.kind(), catalog::SearchIndexKind::Vector);
        assert_eq!(text.kind(), catalog::SearchIndexKind::Text);
        assert_eq!(vector.k(), &count(3));
        assert_eq!(text.k(), &param("k"));
        assert_eq!(vector.result_ceiling(), 3);
        assert_eq!(text.result_ceiling(), ir::MAX_SEARCH_RESULT_COUNT);
        assert_eq!(
            HybridSearchPlan::doc_for_tests(count(3), param("k"), count(5)),
            plan
        );
    }

    #[test]
    fn arm_counts_are_capped_at_the_search_ceiling() {
        let max = ir::MAX_SEARCH_RESULT_COUNT;
        assert!(plan(count(max), count(max), count(2 * max)).is_ok());
        assert_eq!(
            plan(count(max + 1), count(1), count(1)),
            Err(HybridSearchPlanError::ArmCountExceeded {
                kind: catalog::SearchIndexKind::Vector,
                actual: max + 1,
            })
        );
        assert_eq!(
            plan(count(1), count(max + 1), count(1)),
            Err(HybridSearchPlanError::ArmCountExceeded {
                kind: catalog::SearchIndexKind::Text,
                actual: max + 1,
            })
        );
        // The vector arm is checked first.
        assert!(matches!(
            plan(count(max + 1), count(max + 2), count(1)),
            Err(HybridSearchPlanError::ArmCountExceeded {
                kind: catalog::SearchIndexKind::Vector,
                ..
            })
        ));
        // Expression counts are validated at run time.
        assert!(plan(param("k"), param("k"), count(1)).is_ok());
    }

    #[test]
    fn a_literal_limit_must_fit_the_arms() {
        assert!(plan(count(5), count(5), count(10)).is_ok());
        assert_eq!(
            plan(count(5), count(5), count(11)),
            Err(HybridSearchPlanError::LimitExceedsArms {
                limit: 11,
                arms: 10
            })
        );
        // An expression `k` counts as the ceiling, so only a limit that can
        // never pass is rejected.
        assert!(plan(param("k"), count(10), count(810)).is_ok());
        assert_eq!(
            plan(param("k"), count(10), count(811)),
            Err(HybridSearchPlanError::LimitExceedsArms {
                limit: 811,
                arms: 810
            })
        );
        assert!(plan(param("v"), param("t"), count(1600)).is_ok());
        assert_eq!(
            plan(param("v"), param("t"), count(1601)),
            Err(HybridSearchPlanError::LimitExceedsArms {
                limit: 1601,
                arms: 1600
            })
        );
        // An expression limit is validated at run time.
        assert!(plan(count(1), count(1), param("limit")).is_ok());
    }

    #[test]
    fn both_arms_must_share_the_whole_tenant_plan() {
        let scoped = |property: &str| ir::SearchTenantPlan::Scoped {
            property: name(property),
        };
        let mismatches = [
            (scoped("org"), tenant_value("acme")),
            (scoped("org"), ir::SearchTenantPlan::Unscoped),
            (ir::SearchTenantPlan::Unscoped, scoped("org")),
            (scoped("org"), scoped("tenant")),
            (tenant_value("acme"), tenant_value("globex")),
        ];
        for (vector_tenant, text_tenant) in mismatches {
            assert_eq!(
                HybridSearchPlan::new(
                    name("Doc"),
                    vector(count(1), vector_tenant.clone()),
                    text(count(1), text_tenant.clone()),
                    RrfK::DEFAULT,
                    count(1),
                ),
                Err(HybridSearchPlanError::TenantMismatch {
                    vector: HybridTenantScope::from(&vector_tenant),
                    text: HybridTenantScope::from(&text_tenant),
                })
            );
        }

        for tenant in [scoped("org"), tenant_value("acme")] {
            assert!(HybridSearchPlan::new(
                name("Doc"),
                vector(count(1), tenant.clone()),
                text(count(1), tenant),
                RrfK::DEFAULT,
                count(1),
            )
            .is_ok());
        }
    }

    #[test]
    fn hard_upper_bound_needs_every_bound_literal() {
        assert_eq!(
            plan(count(10), count(10), count(10))
                .unwrap()
                .hard_upper_bound(),
            Some(10)
        );
        assert_eq!(
            plan(count(3), count(4), count(7))
                .unwrap()
                .hard_upper_bound(),
            Some(7)
        );
        for (vector_k, text_k, limit) in [
            (param("k"), count(10), count(10)),
            (count(10), param("k"), count(10)),
            (count(10), count(10), param("limit")),
            (param("k"), param("k"), param("limit")),
        ] {
            assert_eq!(
                plan(vector_k, text_k, limit).unwrap().hard_upper_bound(),
                None
            );
        }
    }

    #[test]
    fn estimated_rows_counts_expressions_at_the_ceiling() {
        let max = ir::MAX_SEARCH_RESULT_COUNT;
        let rows =
            |vector_k, text_k, limit| plan(vector_k, text_k, limit).unwrap().estimated_rows();
        assert_eq!(rows(count(3), count(4), count(5)), 5);
        assert_eq!(rows(count(3), count(4), param("limit")), 7);
        assert_eq!(rows(param("k"), count(4), param("limit")), max + 4);
        assert_eq!(rows(param("k"), param("k"), param("limit")), 2 * max);
        assert_eq!(rows(param("k"), param("k"), count(10)), 10);
    }

    #[test]
    fn deserialization_revalidates_the_plan() {
        let valid = plan(count(5), count(5), count(10)).unwrap();
        let json = serde_json::to_value(&valid).unwrap();
        assert_eq!(json["rrf_k"], serde_json::json!(60));
        assert_eq!(
            serde_json::from_value::<HybridSearchPlan>(json.clone()).unwrap(),
            valid
        );

        let mut too_many = json.clone();
        too_many["limit"] = serde_json::json!({ "literal": 11 });
        let error = serde_json::from_value::<HybridSearchPlan>(too_many).unwrap_err();
        assert!(
            error.to_string().contains("at most the 10 results"),
            "{error}"
        );

        let mut big_arm = json.clone();
        big_arm["text"]["k"] = serde_json::json!({ "literal": 801 });
        let error = serde_json::from_value::<HybridSearchPlan>(big_arm).unwrap_err();
        assert!(
            error.to_string().contains("text k must be at most 800"),
            "{error}"
        );

        // Equal tenant properties with different values still mismatch.
        let scoped = HybridSearchPlan::new(
            name("Doc"),
            vector(count(1), tenant_value("acme")),
            text(count(1), tenant_value("acme")),
            RrfK::DEFAULT,
            count(1),
        )
        .unwrap();
        let mut other_value = serde_json::to_value(&scoped).unwrap();
        other_value["text"]["index"]["tenant"] =
            serde_json::to_value(tenant_value("globex")).unwrap();
        let error = serde_json::from_value::<HybridSearchPlan>(other_value).unwrap_err();
        assert!(
            error.to_string().contains("share one tenant scope"),
            "{error}"
        );

        let mut zero_rrf_k = json.clone();
        zero_rrf_k["rrf_k"] = serde_json::json!(0);
        assert!(serde_json::from_value::<HybridSearchPlan>(zero_rrf_k).is_err());

        let mut unknown = json;
        unknown["extra"] = serde_json::json!(1);
        assert!(serde_json::from_value::<HybridSearchPlan>(unknown).is_err());
    }

    #[test]
    fn restricted_plans_tag_the_element_kind() {
        let plan = plan(count(1), count(1), count(1)).unwrap();
        for (restricted, tag) in [
            (RestrictedHybridSearchPlan::Nodes(plan.clone()), "nodes"),
            (RestrictedHybridSearchPlan::Edges(plan), "edges"),
        ] {
            let json = serde_json::to_value(&restricted).unwrap();
            assert!(json.get(tag).is_some(), "{json}");
            assert_eq!(
                serde_json::from_value::<RestrictedHybridSearchPlan>(json).unwrap(),
                restricted
            );
        }
    }

    #[test]
    fn errors_name_their_cause() {
        let cases = [
            (
                HybridSearchPlanError::ArmCountExceeded {
                    kind: catalog::SearchIndexKind::Vector,
                    actual: 801,
                },
                "hybrid search vector k must be at most 800, got 801",
            ),
            (
                HybridSearchPlanError::LimitExceedsArms {
                    limit: 11,
                    arms: 10,
                },
                "hybrid search limit must be at most the 10 results its arms return, got 11",
            ),
            (
                HybridSearchPlanError::NonPositiveLimit,
                "hybrid search limit must be positive, got 0",
            ),
            (
                HybridSearchPlanError::LimitExpression {
                    expected: ir::SearchLimitExpected::PositiveInteger,
                },
                "hybrid search limit must be positive integer",
            ),
            (
                HybridSearchPlanError::TenantMismatch {
                    vector: HybridTenantScope::Unscoped,
                    text: HybridTenantScope::Scoped {
                        property: name("org"),
                    },
                },
                "hybrid search arms must share one tenant scope: the vector index is not tenant-scoped, the text index is scoped by `org` without a tenant value",
            ),
            (
                HybridSearchPlanError::TenantMismatch {
                    vector: HybridTenantScope::ScopedValue {
                        property: name("org"),
                    },
                    text: HybridTenantScope::ScopedValue {
                        property: name("tenant"),
                    },
                },
                "hybrid search arms must share one tenant scope: the vector index is scoped by `org` with a tenant value, the text index is scoped by `tenant` with a tenant value",
            ),
            (
                HybridSearchPlanError::TenantMismatch {
                    vector: HybridTenantScope::from(&tenant_value("acme")),
                    text: HybridTenantScope::from(&tenant_value("globex")),
                },
                "hybrid search arms must share one tenant scope: both indexes are scoped by `org` with a tenant value, but the arms bind different tenant values",
            ),
        ];
        for (error, message) in cases {
            assert_eq!(error.to_string(), message);
        }
    }

    #[test]
    fn tenant_scopes_drop_the_tenant_value() {
        assert_eq!(
            HybridTenantScope::from(&ir::SearchTenantPlan::Unscoped),
            HybridTenantScope::Unscoped
        );
        assert_eq!(
            HybridTenantScope::from(&ir::SearchTenantPlan::Scoped {
                property: name("org"),
            }),
            HybridTenantScope::Scoped {
                property: name("org"),
            }
        );
        assert_eq!(
            HybridTenantScope::from(&tenant_value("acme")),
            HybridTenantScope::from(&tenant_value("globex"))
        );
    }
}
