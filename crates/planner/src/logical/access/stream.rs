//! Selected-lowering access-stream union.

use serde::{Deserialize, Serialize};

use super::{AccessDistinct, AccessFilter, AccessOrder, AccessPath, AccessPipeline, AccessWindow};
use crate::properties;

/// Access-backed stream shape that is detailed enough for selected executable
/// lowering.
///
/// The enum only admits access streams whose payload is available in the
/// logical contract. A terminal cannot be created above a generic
/// detail-free [`PureLogicalOp`](super::super::core::PureLogicalOp), so selected
/// lowering never has to guess which executable operator should be emitted.
///
/// ```
/// use helix_planner::ir::{NodeAccessPlan, NodeAccessSourcePlan};
/// use helix_planner::logical::{AccessPath, AccessStream, NodeAccessPath};
///
/// let source = NodeAccessSourcePlan::new(NodeAccessPlan::AllScan).unwrap();
/// let stream = AccessStream::Path(AccessPath::Node(NodeAccessPath::new(source)));
///
/// assert!(matches!(stream, AccessStream::Path(_)));
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccessStream {
    /// Residual-free access path.
    Path(AccessPath),
    /// Residual filter applied to a residual-free access path.
    Filter(AccessFilter),
    /// Static stream window applied to a residual-free access path.
    Window(AccessWindow),
    /// Required ordering applied to a residual-free access path.
    Order(AccessOrder),
    /// Distinct applied to a residual-free access path.
    Distinct(AccessDistinct),
    /// Composed access-backed stream pipeline.
    Pipeline(AccessPipeline),
}

impl AccessStream {
    /// Base residual-free access path.
    pub const fn access(&self) -> &AccessPath {
        match self {
            Self::Path(access) => access,
            Self::Filter(filter) => filter.access(),
            Self::Window(window) => window.access(),
            Self::Order(order) => order.access(),
            Self::Distinct(distinct) => distinct.access(),
            Self::Pipeline(pipeline) => pipeline.access(),
        }
    }

    /// Whether this stream reads a hybrid search, as its source or as a
    /// pipeline step. Hybrid rows exist only once both arms are fused, so a
    /// count over such a stream reads its rows: there is no hybrid count
    /// cursor.
    ///
    /// ```
    /// use helix_ast::expr::StreamBound;
    /// use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
    /// use helix_planner::catalog::{
    ///     ElementKind, IndexCatalogSnapshot, SearchIndexKey, SearchIndexScope,
    /// };
    /// use helix_planner::ir::{NodeAccessPlan, NodeAccessSourcePlan};
    /// use helix_planner::logical::{AccessPath, AccessStream, NodeAccessPath};
    /// use helix_planner::planning;
    ///
    /// let key = |property| SearchIndexKey::try_new(ElementKind::Node, "Doc", property).unwrap();
    /// let indexes = IndexCatalogSnapshot::default()
    ///     .with_vector(key("embedding"), SearchIndexScope::Unscoped)
    ///     .with_text(key("body"), SearchIndexScope::Unscoped);
    /// let hybrid = planning::search::node_hybrid_search(
    ///     &indexes,
    ///     planning::search::HybridSearchAst {
    ///         label: "Doc",
    ///         tenant_value: None,
    ///         vector: &HybridVectorArm::new("embedding", vec![1.0, 0.0], 5),
    ///         text: &HybridTextArm::new("body", "graph", 5),
    ///         rrf_k: RrfK::DEFAULT,
    ///         limit: &StreamBound::Literal(5),
    ///     },
    /// )
    /// .unwrap();
    /// let path = |plan| {
    ///     AccessPath::Node(NodeAccessPath::new(NodeAccessSourcePlan::new(plan).unwrap()))
    /// };
    ///
    /// let scan = AccessStream::Path(path(NodeAccessPlan::AllScan));
    /// let fused = AccessStream::Path(path(NodeAccessPlan::HybridSearch {
    ///     plan: Box::new(hybrid),
    /// }));
    ///
    /// assert!(!scan.reads_hybrid_search());
    /// assert!(fused.reads_hybrid_search());
    /// ```
    pub fn reads_hybrid_search(&self) -> bool {
        self.access().reads_hybrid_search()
            || matches!(self, Self::Pipeline(pipeline) if pipeline
                .ops()
                .iter()
                .any(|op| matches!(op, super::StreamPipelineOp::HybridSearch { .. })))
    }

    /// Effect introduced by the access stream.
    pub fn effect(&self) -> properties::EffectKind {
        match self {
            Self::Pipeline(pipeline) => pipeline.effect(),
            Self::Path(_)
            | Self::Filter(_)
            | Self::Window(_)
            | Self::Order(_)
            | Self::Distinct(_) => properties::EffectKind::Pure,
        }
    }
}
