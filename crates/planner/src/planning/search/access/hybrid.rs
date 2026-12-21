//! Hybrid search plan builders.
//!
//! Each arm goes through the single-search builder of its kind, so arms fail
//! exactly like the single searches (missing index, bad query input, zero
//! `k`, tenant errors, empty names). The fused step then validates its
//! `limit` and the whole plan through [`ir::HybridSearchPlan::new`].

use helix_ast::expr::StreamBound;
use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
use helix_ast::value::PropertyInput;

use super::{edge, node};
use crate::{catalog, error, ir};

/// The AST fields of one hybrid search step, borrowed.
///
/// A plain argument bundle for [`node_hybrid_search`] and
/// [`edge_hybrid_search`]; it carries no invariant of its own.
#[derive(Debug, Clone, Copy)]
pub struct HybridSearchAst<'a> {
    /// Label both arms search.
    pub label: &'a str,
    /// Tenant value both arms bind, if any.
    pub tenant_value: Option<&'a PropertyInput>,
    /// Vector arm.
    pub vector: &'a HybridVectorArm,
    /// BM25 arm.
    pub text: &'a HybridTextArm,
    /// RRF smoothing constant.
    pub rrf_k: RrfK,
    /// Most fused rows returned.
    pub limit: &'a StreamBound,
}

/// Build a node hybrid search plan.
///
/// ```
/// use helix_ast::expr::StreamBound;
/// use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
/// use helix_planner::catalog::{
///     ElementKind, IndexCatalogSnapshot, SearchIndexKey, SearchIndexScope,
/// };
/// use helix_planner::{error, ir, planning};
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
/// let vector = HybridVectorArm::new("embedding", vec![1.0, 0.0], 50);
/// let text = HybridTextArm::new("body", "graph", 50);
/// let step = |limit| planning::search::HybridSearchAst {
///     label: "Doc",
///     tenant_value: None,
///     vector: &vector,
///     text: &text,
///     rrf_k: RrfK::DEFAULT,
///     limit,
/// };
///
/// let plan = planning::search::node_hybrid_search(&indexes, step(&StreamBound::Literal(10)))
///     .unwrap();
/// assert_eq!(plan.label().as_ref(), "Doc");
/// assert_eq!(plan.hard_upper_bound(), Some(10));
///
/// assert_eq!(
///     planning::search::node_hybrid_search(&indexes, step(&StreamBound::Literal(101))),
///     Err(error::PlannerError::InvalidHybridSearch(
///         ir::HybridSearchPlanError::LimitExceedsArms { limit: 101, arms: 100 }
///     ))
/// );
/// ```
pub fn node_hybrid_search(
    indexes: &catalog::IndexCatalogSnapshot,
    step: HybridSearchAst<'_>,
) -> Result<ir::HybridSearchPlan, error::PlannerError> {
    let vector = node::node_vector_search(
        indexes,
        step.label,
        &step.vector.property,
        step.tenant_value,
        &step.vector.query_vector,
        &step.vector.k,
    )?;
    let text = node::node_text_search(
        indexes,
        step.label,
        &step.text.property,
        step.tenant_value,
        &step.text.query_text,
        &step.text.k,
    )?;
    let (
        ir::NodeAccessPlan::VectorSearch {
            key,
            index,
            query_vector,
            k,
        },
        ir::NodeAccessPlan::TextSearch {
            key: text_key,
            index: text_index,
            query_text,
            k: text_k,
        },
    ) = (vector.plan, text.plan)
    else {
        unreachable!("node search builders return their own access family")
    };
    hybrid_search_plan(
        key.label,
        ir::HybridVectorArmPlan {
            property: key.property,
            index,
            query_vector,
            k,
        },
        ir::HybridTextArmPlan {
            property: text_key.property,
            index: text_index,
            query_text,
            k: text_k,
        },
        step,
    )
}

/// Build an edge hybrid search plan. Validates like [`node_hybrid_search`],
/// against edge indexes.
///
/// ```
/// use helix_ast::expr::StreamBound;
/// use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
/// use helix_planner::catalog::{
///     ElementKind, IndexCatalogSnapshot, SearchIndexKey, SearchIndexScope,
/// };
/// use helix_planner::{error, planning};
///
/// let key = |property| SearchIndexKey::try_new(ElementKind::Edge, "CITES", property).unwrap();
/// let indexes = IndexCatalogSnapshot::default()
///     .with_vector(key("embedding"), SearchIndexScope::Unscoped)
///     .with_text(key("body"), SearchIndexScope::Unscoped);
/// let vector = HybridVectorArm::new("embedding", vec![1.0, 0.0], 5);
/// let text = HybridTextArm::new("body", "graph", 5);
/// let step = planning::search::HybridSearchAst {
///     label: "CITES",
///     tenant_value: None,
///     vector: &vector,
///     text: &text,
///     rrf_k: RrfK::DEFAULT,
///     limit: &StreamBound::Literal(10),
/// };
///
/// let plan = planning::search::edge_hybrid_search(&indexes, step).unwrap();
/// assert_eq!(plan.label().as_ref(), "CITES");
/// assert_eq!(plan.hard_upper_bound(), Some(10));
///
/// // Node indexes never serve an edge search, nor edge indexes a node search.
/// assert!(matches!(
///     planning::search::node_hybrid_search(&indexes, step),
///     Err(error::PlannerError::MissingSearchIndex { .. })
/// ));
/// ```
pub fn edge_hybrid_search(
    indexes: &catalog::IndexCatalogSnapshot,
    step: HybridSearchAst<'_>,
) -> Result<ir::HybridSearchPlan, error::PlannerError> {
    let vector = edge::edge_vector_search(
        indexes,
        step.label,
        &step.vector.property,
        step.tenant_value,
        &step.vector.query_vector,
        &step.vector.k,
    )?;
    let text = edge::edge_text_search(
        indexes,
        step.label,
        &step.text.property,
        step.tenant_value,
        &step.text.query_text,
        &step.text.k,
    )?;
    let (
        ir::EdgeAccessPlan::VectorSearch {
            key,
            index,
            query_vector,
            k,
        },
        ir::EdgeAccessPlan::TextSearch {
            key: text_key,
            index: text_index,
            query_text,
            k: text_k,
        },
    ) = (vector.plan, text.plan)
    else {
        unreachable!("edge search builders return their own access family")
    };
    hybrid_search_plan(
        key.label,
        ir::HybridVectorArmPlan {
            property: key.property,
            index,
            query_vector,
            k,
        },
        ir::HybridTextArmPlan {
            property: text_key.property,
            index: text_index,
            query_text,
            k: text_k,
        },
        step,
    )
}

/// Validate the fused `limit` and the whole plan once both arms are built.
fn hybrid_search_plan(
    label: ir::NonEmptyString,
    vector: ir::HybridVectorArmPlan,
    text: ir::HybridTextArmPlan,
    step: HybridSearchAst<'_>,
) -> Result<ir::HybridSearchPlan, error::PlannerError> {
    let limit = ir::SearchLimitPlan::new(step.limit.clone()).map_err(|err| match err {
        ir::SearchLimitPlanError::NonPositiveLiteral { .. } => {
            error::PlannerError::InvalidHybridSearch(ir::HybridSearchPlanError::NonPositiveLimit)
        }
        ir::SearchLimitPlanError::StaticLiteral { expected } => {
            error::PlannerError::InvalidHybridSearch(ir::HybridSearchPlanError::LimitExpression {
                expected,
            })
        }
        ir::SearchLimitPlanError::Expression(err) => err.into(),
    })?;
    ir::HybridSearchPlan::new(label, vector, text, step.rrf_k, limit)
        .map_err(error::PlannerError::InvalidHybridSearch)
}
