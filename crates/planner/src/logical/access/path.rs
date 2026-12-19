//! Residual-free access path contracts.

use serde::{Deserialize, Serialize};

use crate::{ir, properties};

mod source_kind;

pub use source_kind::AccessSourceKind;

/// Residual-free node or edge access candidate.
///
/// The node and edge variants wrap source-only access plans, so a residual
/// filter cannot be hidden inside an access-path implementation rule.
///
/// ```
/// use helix_planner::ir::{NodeAccessPlan, NodeAccessSourcePlan};
/// use helix_planner::logical::{AccessPath, NodeAccessPath};
/// use helix_planner::properties::ElementKind;
///
/// let source = NodeAccessSourcePlan::new(NodeAccessPlan::AllScan).unwrap();
/// let access = AccessPath::Node(NodeAccessPath::new(source));
///
/// assert_eq!(access.element(), ElementKind::Node);
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccessPath {
    /// Node-producing access path.
    Node(NodeAccessPath),
    /// Edge-producing access path.
    Edge(EdgeAccessPath),
}

impl AccessPath {
    /// Element kind produced by this access path.
    pub const fn element(&self) -> properties::ElementKind {
        match self {
            Self::Node(_) => properties::ElementKind::Node,
            Self::Edge(_) => properties::ElementKind::Edge,
        }
    }

    /// Top-level source family used by optimizer rule scheduling.
    pub fn source_kind(&self) -> AccessSourceKind {
        match self {
            Self::Node(path) => source_kind::classify_node(path.source().as_ref()),
            Self::Edge(path) => source_kind::classify_edge(path.source().as_ref()),
        }
    }

    /// Whether this path is exactly a typed empty node/edge source.
    ///
    /// This does not inspect set children. Set simplification rules own
    /// recursive empty-set normalization.
    ///
    /// ```
    /// use helix_planner::ir::{NodeAccessPlan, NodeAccessSourcePlan};
    /// use helix_planner::logical::{AccessPath, NodeAccessPath};
    ///
    /// let source = NodeAccessSourcePlan::new(NodeAccessPlan::Empty).unwrap();
    /// let access = AccessPath::Node(NodeAccessPath::new(source));
    ///
    /// assert!(access.is_direct_empty());
    /// ```
    pub fn is_direct_empty(&self) -> bool {
        self.source_kind() == AccessSourceKind::Empty
    }

    /// Whether this path reads a hybrid search. Its rows exist only once
    /// both arms are fused, so a count over it reads those rows: there is no
    /// hybrid count cursor.
    ///
    /// ```
    /// use helix_ast::expr::StreamBound;
    /// use helix_ast::hybrid::{HybridTextArm, HybridVectorArm, RrfK};
    /// use helix_planner::catalog::{
    ///     ElementKind, IndexCatalogSnapshot, SearchIndexKey, SearchIndexScope,
    /// };
    /// use helix_planner::ir::{NodeAccessPlan, NodeAccessSourcePlan};
    /// use helix_planner::logical::{AccessPath, NodeAccessPath};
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
    /// assert!(!path(NodeAccessPlan::AllScan).reads_hybrid_search());
    /// assert!(path(NodeAccessPlan::HybridSearch {
    ///     plan: Box::new(hybrid),
    /// })
    /// .reads_hybrid_search());
    /// ```
    pub fn reads_hybrid_search(&self) -> bool {
        match self {
            Self::Node(path) => {
                matches!(
                    path.source().as_ref(),
                    ir::NodeAccessPlan::HybridSearch { .. }
                )
            }
            Self::Edge(path) => {
                matches!(
                    path.source().as_ref(),
                    ir::EdgeAccessPlan::HybridSearch { .. }
                )
            }
        }
    }

    /// Whether a filter over this path must keep each row it accepts as it
    /// is, so it cannot become a set intersection.
    ///
    /// IDs read from a parameter or a saved stream keep their repeats, which
    /// an intersection would emit once. Search rows are ranked and carry
    /// `$distance` or `$score`, which no index row carries, so an
    /// intersection with an index set would match none of them. Point IDs
    /// are distinct by construction and every index or scan source emits
    /// each element once with no row state, so those can be intersected.
    ///
    /// The match names every source kind, so a new kind must be classified
    /// here before it compiles.
    ///
    /// ```
    /// use helix_planner::ir::{
    ///     AtLeast, ElementIds, NodeAccessPlan, NodeAccessSourcePlan, NonEmptyString,
    /// };
    /// use helix_planner::logical::{AccessPath, NodeAccessPath};
    ///
    /// let path = |plan| {
    ///     AccessPath::Node(NodeAccessPath::new(NodeAccessSourcePlan::new(plan).unwrap()))
    /// };
    /// let param = NodeAccessPlan::FromParam {
    ///     param: NonEmptyString::new("ids").unwrap(),
    /// };
    /// let points = NodeAccessPlan::PointIds {
    ///     ids: ElementIds::new(AtLeast::<_, 1>::from_one_and_rest(7, vec![9])).unwrap(),
    /// };
    ///
    /// assert!(path(param).must_keep_rows());
    /// assert!(!path(points).must_keep_rows());
    /// assert!(!path(NodeAccessPlan::AllScan).must_keep_rows());
    /// ```
    pub fn must_keep_rows(&self) -> bool {
        match self.source_kind() {
            AccessSourceKind::Runtime | AccessSourceKind::Search => true,
            AccessSourceKind::Empty
            | AccessSourceKind::PointIds
            | AccessSourceKind::Scan
            | AccessSourceKind::Equality
            | AccessSourceKind::Range
            | AccessSourceKind::Intersection
            | AccessSourceKind::Union => false,
        }
    }

    /// Whether access-set canonicalization can rewrite this path.
    ///
    /// ```
    /// use helix_planner::ir::{AtLeast, NodeAccessPlan, NodeAccessSourcePlan};
    /// use helix_planner::logical::{AccessPath, NodeAccessPath};
    ///
    /// let empty = NodeAccessSourcePlan::new(NodeAccessPlan::Empty).unwrap();
    /// let scan = NodeAccessSourcePlan::new(NodeAccessPlan::AllScan).unwrap();
    /// let access = AccessPath::Node(NodeAccessPath::new(
    ///     NodeAccessSourcePlan::new(NodeAccessPlan::Union(
    ///         AtLeast::<_, 2>::from_pair(empty, scan),
    ///     )).unwrap(),
    /// ));
    ///
    /// assert!(access.has_set_canonicalization_candidate());
    /// ```
    pub fn has_set_canonicalization_candidate(&self) -> bool {
        match self {
            Self::Node(path) => path.source().has_set_canonicalization_candidate(),
            Self::Edge(path) => path.source().has_set_canonicalization_candidate(),
        }
    }

    /// Whether access-source subsumption can remove a redundant set child.
    ///
    /// ```
    /// use helix_planner::ir::{AtLeast, NodeAccessPlan, NodeAccessSourcePlan, NonEmptyString};
    /// use helix_planner::logical::{AccessPath, NodeAccessPath};
    ///
    /// let all = NodeAccessSourcePlan::new(NodeAccessPlan::AllScan).unwrap();
    /// let users = NodeAccessSourcePlan::new(NodeAccessPlan::LabelScan {
    ///     label: NonEmptyString::new("User").unwrap(),
    /// }).unwrap();
    /// let access = AccessPath::Node(NodeAccessPath::new(
    ///     NodeAccessSourcePlan::new(NodeAccessPlan::Union(
    ///         AtLeast::<_, 2>::from_pair(all, users),
    ///     )).unwrap(),
    /// ));
    ///
    /// assert!(access.has_set_subsumption_candidate());
    /// ```
    pub fn has_set_subsumption_candidate(&self) -> bool {
        match self {
            Self::Node(path) => path.source().has_set_subsumption_candidate(),
            Self::Edge(path) => path.source().has_set_subsumption_candidate(),
        }
    }

    /// Build a typed empty access path with the same element family.
    ///
    /// ```
    /// use helix_planner::ir::{EdgeAccessPlan, EdgeAccessSourcePlan};
    /// use helix_planner::logical::{AccessPath, EdgeAccessPath};
    /// use helix_planner::properties::ElementKind;
    ///
    /// let source = EdgeAccessSourcePlan::new(EdgeAccessPlan::AllScan).unwrap();
    /// let access = AccessPath::Edge(EdgeAccessPath::new(source));
    /// let empty = access.empty_like();
    ///
    /// assert_eq!(empty.element(), ElementKind::Edge);
    /// assert!(empty.is_direct_empty());
    /// ```
    pub fn empty_like(&self) -> Self {
        match self {
            Self::Node(_) => Self::Node(NodeAccessPath::new(
                ir::NodeAccessSourcePlan::from_unfiltered(ir::NodeAccessPlan::Empty),
            )),
            Self::Edge(_) => Self::Edge(EdgeAccessPath::new(
                ir::EdgeAccessSourcePlan::from_unfiltered(ir::EdgeAccessPlan::Empty),
            )),
        }
    }

    /// Return a proven hard upper cardinality bound for this access path.
    ///
    /// ```
    /// use helix_planner::ir::{AtLeast, ElementIds, NodeAccessPlan, NodeAccessSourcePlan};
    /// use helix_planner::logical::{AccessPath, NodeAccessPath};
    ///
    /// let ids = ElementIds::new(AtLeast::<_, 1>::from_one_and_rest(7, vec![9])).unwrap();
    /// let source = NodeAccessSourcePlan::new(NodeAccessPlan::PointIds { ids }).unwrap();
    /// let access = AccessPath::Node(NodeAccessPath::new(source));
    ///
    /// assert_eq!(access.hard_cardinality_upper_bound(), Some(2));
    /// ```
    pub fn hard_cardinality_upper_bound(&self) -> Option<usize> {
        match self {
            Self::Node(path) => path.source().hard_cardinality_upper_bound(),
            Self::Edge(path) => path.source().hard_cardinality_upper_bound(),
        }
    }

    /// Return the label common to every residual-free branch of this access path.
    ///
    /// ```
    /// use helix_planner::ir::{NodeAccessPlan, NodeAccessSourcePlan, NonEmptyString};
    /// use helix_planner::logical::{AccessPath, NodeAccessPath};
    ///
    /// let label = NonEmptyString::new("User").unwrap();
    /// let source = NodeAccessSourcePlan::new(NodeAccessPlan::LabelScan {
    ///     label: label.clone(),
    /// }).unwrap();
    /// let access = AccessPath::Node(NodeAccessPath::new(source));
    ///
    /// assert_eq!(access.common_label(), Some(&label));
    /// ```
    pub fn common_label(&self) -> Option<&ir::NonEmptyString> {
        match self {
            Self::Node(path) => path.common_label(),
            Self::Edge(path) => path.common_label(),
        }
    }
}

/// Residual-free node access path.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeAccessPath {
    source: ir::NodeAccessSourcePlan,
}

impl NodeAccessPath {
    /// Build a residual-free node access path.
    pub fn new(source: ir::NodeAccessSourcePlan) -> Self {
        Self { source }
    }

    /// Source access plan.
    pub fn source(&self) -> &ir::NodeAccessSourcePlan {
        &self.source
    }

    /// Return the label common to every residual-free branch of this node path.
    pub fn common_label(&self) -> Option<&ir::NonEmptyString> {
        self.source.common_label()
    }
}

/// Residual-free edge access path.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EdgeAccessPath {
    source: ir::EdgeAccessSourcePlan,
}

impl EdgeAccessPath {
    /// Build a residual-free edge access path.
    pub fn new(source: ir::EdgeAccessSourcePlan) -> Self {
        Self { source }
    }

    /// Source access plan.
    pub fn source(&self) -> &ir::EdgeAccessSourcePlan {
        &self.source
    }

    /// Return the label common to every residual-free branch of this edge path.
    pub fn common_label(&self) -> Option<&ir::NonEmptyString> {
        self.source.common_label()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node_source(plan: ir::NodeAccessPlan) -> AccessPath {
        AccessPath::Node(NodeAccessPath::new(
            ir::NodeAccessSourcePlan::from_unfiltered(plan),
        ))
    }

    fn edge_source(plan: ir::EdgeAccessPlan) -> AccessPath {
        AccessPath::Edge(EdgeAccessPath::new(
            ir::EdgeAccessSourcePlan::from_unfiltered(plan),
        ))
    }

    #[test]
    fn access_path_hard_cardinality_upper_bound_delegates_to_element_source() {
        let point_ids =
            ir::ElementIds::new(ir::AtLeast::<_, 1>::from_one_and_rest(7, vec![9])).unwrap();
        let node = node_source(ir::NodeAccessPlan::PointIds { ids: point_ids });
        let edge = edge_source(ir::EdgeAccessPlan::AllScan);

        assert_eq!(node.hard_cardinality_upper_bound(), Some(2));
        assert_eq!(edge.hard_cardinality_upper_bound(), None);
    }

    #[test]
    fn access_path_direct_empty_and_empty_like_preserve_element_family() {
        let node = node_source(ir::NodeAccessPlan::AllScan);
        let empty_node = node.empty_like();
        let edge = edge_source(ir::EdgeAccessPlan::Empty);
        let empty_edge = edge.empty_like();

        assert!(!node.is_direct_empty());
        assert!(empty_node.is_direct_empty());
        assert_eq!(empty_node.element(), properties::ElementKind::Node);
        assert!(edge.is_direct_empty());
        assert!(empty_edge.is_direct_empty());
        assert_eq!(empty_edge.element(), properties::ElementKind::Edge);
    }

    #[test]
    fn filters_must_keep_the_rows_of_runtime_and_search_paths_only() {
        let name = |value: &str| ir::NonEmptyString::new(value).unwrap();
        let index = || ir::SearchIndexPlan {
            index_id: name("search_idx"),
            tenant: ir::SearchTenantPlan::Unscoped,
        };
        let k = || ir::SearchLimitPlan::Literal(std::num::NonZeroUsize::new(3).unwrap());
        let query_vector = || {
            ir::VectorQueryInputPlan::new(helix_ast::value::PropertyInput::from(
                helix_ast::value::PropertyValue::F32Array(vec![0.5]),
            ))
            .unwrap()
        };
        let query_text = || {
            ir::TextQueryInputPlan::new(helix_ast::value::PropertyInput::from(
                helix_ast::value::PropertyValue::from("planner"),
            ))
            .unwrap()
        };
        let point_ids = || ir::ElementIds::new(ir::AtLeast::<_, 1>::from_one(7)).unwrap();
        let hybrid = || Box::new(ir::HybridSearchPlan::doc_for_tests(k(), k(), k()));
        // Repeats, or ranked rows with `$distance`, `$score` or `$rrf_score`.
        for path in [
            node_source(ir::NodeAccessPlan::FromParam { param: name("ids") }),
            node_source(ir::NodeAccessPlan::FromVar {
                variable: name("saved"),
            }),
            node_source(ir::NodeAccessPlan::VectorSearch {
                key: crate::catalog::NodeSearchIndexKey::try_new("Doc", "embedding").unwrap(),
                index: index(),
                query_vector: query_vector(),
                k: k(),
            }),
            node_source(ir::NodeAccessPlan::TextSearch {
                key: crate::catalog::NodeSearchIndexKey::try_new("Doc", "body").unwrap(),
                index: index(),
                query_text: query_text(),
                k: k(),
            }),
            edge_source(ir::EdgeAccessPlan::FromParam { param: name("ids") }),
            edge_source(ir::EdgeAccessPlan::VectorSearch {
                key: crate::catalog::EdgeSearchIndexKey::try_new("LINKS", "embedding").unwrap(),
                index: index(),
                query_vector: query_vector(),
                k: k(),
            }),
            edge_source(ir::EdgeAccessPlan::TextSearch {
                key: crate::catalog::EdgeSearchIndexKey::try_new("LINKS", "note").unwrap(),
                index: index(),
                query_text: query_text(),
                k: k(),
            }),
            node_source(ir::NodeAccessPlan::HybridSearch { plan: hybrid() }),
            edge_source(ir::EdgeAccessPlan::HybridSearch { plan: hybrid() }),
        ] {
            assert!(path.must_keep_rows(), "{path:?}");
        }

        // Each element once, with no row state.
        for path in [
            node_source(ir::NodeAccessPlan::Empty),
            node_source(ir::NodeAccessPlan::PointIds { ids: point_ids() }),
            node_source(ir::NodeAccessPlan::AllScan),
            node_source(ir::NodeAccessPlan::LabelScan { label: name("Doc") }),
            edge_source(ir::EdgeAccessPlan::PointIds { ids: point_ids() }),
            edge_source(ir::EdgeAccessPlan::LabelScan {
                label: name("LINKS"),
            }),
        ] {
            assert!(!path.must_keep_rows(), "{path:?}");
        }
    }
}
