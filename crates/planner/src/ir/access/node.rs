//! Node access-plan contracts.

mod analysis;
mod branch;
mod membership;
mod source;

use serde::{Deserialize, Serialize};

use crate::catalog;

use crate::ir;

pub use branch::{NodeResidualBranch, NodeResidualBranches};
pub use membership::{
    NodeIndexMembershipError, NodeIndexMembershipPlan, NodeMembershipOutsideLabel,
    NodeMembershipSet,
};
pub use source::NodeAccessSourcePlan;

/// Node access plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeAccessPlan {
    /// Known empty node source.
    Empty,
    /// Point get concrete IDs.
    PointIds {
        /// Non-empty concrete IDs.
        ids: ir::ElementIds,
    },
    /// Runtime parameter IDs.
    FromParam {
        /// Parameter name.
        param: ir::NonEmptyString,
    },
    /// Variable node set.
    FromVar {
        /// Variable name.
        variable: ir::NonEmptyString,
    },
    /// Full node scan.
    AllScan,
    /// Label scan.
    LabelScan {
        /// Node label.
        label: ir::NonEmptyString,
    },
    /// Equality index lookup.
    EqualityIndex {
        /// Index metadata.
        index: catalog::NodeEqualityIndexMeta,
        /// Key.
        key: catalog::ScopedPropertyKey,
        /// Lookup value.
        value: ir::IndexValue,
    },
    /// Range index scan.
    RangeIndex {
        /// Index metadata.
        index: catalog::NodeRangeIndexMeta,
        /// Key.
        key: catalog::ScopedPropertyDirectionKey,
        /// Range bounds.
        range: ir::IndexRange,
        /// Traversal within the physical lane.
        #[serde(default)]
        iteration: ir::RangeScanIteration,
    },
    /// Vector search.
    VectorSearch {
        /// Key.
        key: catalog::NodeSearchIndexKey,
        /// Search index execution plan.
        index: ir::SearchIndexPlan,
        /// Query vector.
        query_vector: ir::VectorQueryInputPlan,
        /// Result count.
        k: ir::SearchLimitPlan,
    },
    /// Text search.
    TextSearch {
        /// Key.
        key: catalog::NodeSearchIndexKey,
        /// Search index execution plan.
        index: ir::SearchIndexPlan,
        /// Query text.
        query_text: ir::TextQueryInputPlan,
        /// Result count.
        k: ir::SearchLimitPlan,
    },
    /// Set intersection. A pure-secondary intersection is ordered only when a
    /// direct range child is selected as its executable driver; otherwise it
    /// is unordered.
    Intersect(ir::AtLeast<NodeAccessSourcePlan, 2>),
    /// Set union.
    Union(ir::AtLeast<NodeAccessSourcePlan, 2>),
    /// Residual-free candidate source with residual filtering.
    ScanThenFilter {
        /// Candidate source. This cannot itself be a filtered access plan.
        source: NodeAccessSourcePlan,
        /// Residual predicate.
        residual: ir::PredicatePlan,
    },
    /// Rows of each branch's index set that its residual accepts; a row
    /// matches when some branch holds and accepts it. Every branch reads an
    /// index-only set, so no branch scans.
    BranchResidualUnion(NodeResidualBranches),
    /// The scope's rows its residual accepts, with substring-index
    /// candidates for the residual's substring conjuncts (see
    /// [`ir::SubstringFilterPlan`]). Exact as a whole, like
    /// `ScanThenFilter` over the same scope and residual.
    SubstringFilter(ir::SubstringFilterPlan<NodeAccessSourcePlan>),
}

impl AsRef<NodeAccessPlan> for NodeAccessPlan {
    fn as_ref(&self) -> &Self {
        self
    }
}

impl NodeAccessPlan {
    /// Union of index-only sets, each filtered by its own residual, or `None`
    /// unless there are at least two branches, at least one has a residual,
    /// and every branch source is an index-only set.
    pub fn branch_residual_union(branches: Vec<NodeResidualBranch>) -> Option<Self> {
        NodeResidualBranches::new(branches).map(Self::BranchResidualUnion)
    }

    /// Whether every leaf can participate in one executable secondary ID set.
    pub(crate) fn is_secondary_set_eligible(&self) -> bool {
        analysis::secondary_set_eligible(self)
    }

    /// Return the direct label proven by this single node access operator.
    ///
    /// Set plans use [`NodeAccessSourcePlan::common_label`] because their
    /// common label must be derived from all child sources.
    ///
    /// ```
    /// use helix_planner::ir::{NodeAccessPlan, NonEmptyString};
    ///
    /// let label = NonEmptyString::new("User").unwrap();
    /// let scan = NodeAccessPlan::LabelScan {
    ///     label: label.clone(),
    /// };
    ///
    /// assert_eq!(scan.direct_label(), Some(&label));
    /// assert!(NodeAccessPlan::AllScan.direct_label().is_none());
    /// ```
    pub fn direct_label(&self) -> Option<&ir::NonEmptyString> {
        analysis::direct_label(self)
    }
}

#[cfg(test)]
mod tests;
