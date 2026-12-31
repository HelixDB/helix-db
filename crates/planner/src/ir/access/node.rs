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
    /// Label-scoped rows ordered by a range index, including rows missing the
    /// indexed property in full `ORDER BY` total order.
    OrderedRange {
        /// Index metadata.
        index: catalog::NodeRangeIndexMeta,
        /// Key.
        key: catalog::ScopedPropertyDirectionKey,
        /// Traversal within the physical lane.
        #[serde(default)]
        iteration: ir::RangeScanIteration,
        /// Label-scoped rows ordered by the index.
        scope: Box<NodeAccessSourcePlan>,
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
    /// Reciprocal rank fusion of one vector and one BM25 search over one
    /// node label. Rows are ordered `$rrf_score` descending, `$id`
    /// ascending.
    HybridSearch {
        /// Validated hybrid search plan.
        plan: Box<ir::HybridSearchPlan>,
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
mod tests {
    use std::num::NonZeroUsize;

    use helix_ast::value::{PropertyInput, PropertyValue};

    use super::*;

    fn source(plan: NodeAccessPlan) -> NodeAccessSourcePlan {
        NodeAccessSourcePlan::from_unfiltered(plan)
    }

    fn ids(values: Vec<u64>) -> ir::ElementIds {
        ir::ElementIds::new(ir::AtLeast::<_, 1>::try_from_vec(values).unwrap()).unwrap()
    }

    fn equality_value() -> ir::IndexValue {
        ir::IndexValue::Literal(
            ir::SecondaryIndexLiteral::new(PropertyValue::from("user@example.test")).unwrap(),
        )
    }

    fn literal_limit(value: usize) -> ir::SearchLimitPlan {
        ir::SearchLimitPlan::Literal(NonZeroUsize::new(value).unwrap())
    }

    fn vector_search(k: ir::SearchLimitPlan) -> NodeAccessPlan {
        NodeAccessPlan::VectorSearch {
            key: catalog::NodeSearchIndexKey::try_new("Doc", "embedding").unwrap(),
            index: ir::SearchIndexPlan {
                index_id: ir::NonEmptyString::new("doc_embedding").unwrap(),
                tenant: ir::SearchTenantPlan::Unscoped,
            },
            query_vector: ir::VectorQueryInputPlan::new(PropertyInput::from(
                PropertyValue::F32Array(vec![0.1]),
            ))
            .unwrap(),
            k,
        }
    }

    fn label_scan(label: &str) -> NodeAccessSourcePlan {
        source(NodeAccessPlan::LabelScan {
            label: ir::NonEmptyString::new(label).unwrap(),
        })
    }

    #[test]
    fn secondary_set_eligibility_covers_nested_and_mixed_node_trees() {
        let range = NodeAccessPlan::RangeIndex {
            iteration: crate::ir::RangeScanIteration::Forward,
            index: catalog::NodeRangeIndexMeta::try_new("user_age").unwrap(),
            key: catalog::ScopedPropertyDirectionKey::try_new(
                "User",
                "age",
                helix_ast::index::RangeIndexDirection::Asc,
            )
            .unwrap(),
            range: ir::IndexRange::All,
        };
        let nested = NodeAccessPlan::Intersect(ir::AtLeast::from_pair(
            source(NodeAccessPlan::Empty),
            source(NodeAccessPlan::Union(ir::AtLeast::from_pair(
                source(NodeAccessPlan::Empty),
                source(range.clone()),
            ))),
        ));
        let mixed = NodeAccessPlan::Intersect(ir::AtLeast::from_pair(
            source(range),
            source(NodeAccessPlan::AllScan),
        ));

        assert!(nested.is_secondary_set_eligible());
        assert!(!mixed.is_secondary_set_eligible());
    }

    #[test]
    fn node_access_direct_label_covers_label_index_and_search_sources() {
        let user = ir::NonEmptyString::new("User").unwrap();

        for plan in [
            NodeAccessPlan::LabelScan {
                label: user.clone(),
            },
            NodeAccessPlan::EqualityIndex {
                index: catalog::NodeEqualityIndexMeta::try_new("user_email").unwrap(),
                key: catalog::ScopedPropertyKey::try_new("User", "email").unwrap(),
                value: equality_value(),
            },
            NodeAccessPlan::RangeIndex {
                iteration: crate::ir::RangeScanIteration::Forward,
                index: catalog::NodeRangeIndexMeta::try_new("user_age").unwrap(),
                key: catalog::ScopedPropertyDirectionKey::try_new(
                    "User",
                    "age",
                    helix_ast::index::RangeIndexDirection::Asc,
                )
                .unwrap(),
                range: ir::IndexRange::All,
            },
            NodeAccessPlan::VectorSearch {
                key: catalog::NodeSearchIndexKey::try_new("User", "embedding").unwrap(),
                index: ir::SearchIndexPlan {
                    index_id: ir::NonEmptyString::new("user_embedding").unwrap(),
                    tenant: ir::SearchTenantPlan::Unscoped,
                },
                query_vector: ir::VectorQueryInputPlan::new(PropertyInput::from(
                    PropertyValue::F32Array(vec![0.1]),
                ))
                .unwrap(),
                k: literal_limit(3),
            },
            NodeAccessPlan::TextSearch {
                key: catalog::NodeSearchIndexKey::try_new("User", "bio").unwrap(),
                index: ir::SearchIndexPlan {
                    index_id: ir::NonEmptyString::new("user_bio").unwrap(),
                    tenant: ir::SearchTenantPlan::Unscoped,
                },
                query_text: ir::TextQueryInputPlan::new(PropertyInput::from("hello")).unwrap(),
                k: literal_limit(3),
            },
        ] {
            assert_eq!(plan.direct_label(), Some(&user));
        }

        assert!(NodeAccessPlan::AllScan.direct_label().is_none());
    }

    #[test]
    fn node_source_common_label_requires_every_set_branch_to_match() {
        let user = ir::NonEmptyString::new("User").unwrap();
        let homogeneous = source(NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
            source(NodeAccessPlan::LabelScan {
                label: user.clone(),
            }),
            source(NodeAccessPlan::EqualityIndex {
                index: catalog::NodeEqualityIndexMeta::try_new("user_email").unwrap(),
                key: catalog::ScopedPropertyKey::try_new("User", "email").unwrap(),
                value: equality_value(),
            }),
        )));
        let mixed = source(NodeAccessPlan::Intersect(ir::AtLeast::<_, 2>::from_pair(
            source(NodeAccessPlan::LabelScan {
                label: user.clone(),
            }),
            source(NodeAccessPlan::LabelScan {
                label: ir::NonEmptyString::new("Account").unwrap(),
            }),
        )));
        let unscoped = source(NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
            source(NodeAccessPlan::LabelScan {
                label: user.clone(),
            }),
            source(NodeAccessPlan::AllScan),
        )));

        assert_eq!(homogeneous.common_label(), Some(&user));
        assert!(mixed.common_label().is_none());
        assert!(unscoped.common_label().is_none());
    }

    #[test]
    fn node_source_hard_cardinality_upper_bound_covers_static_sources() {
        assert_eq!(
            source(NodeAccessPlan::Empty).hard_cardinality_upper_bound(),
            Some(0)
        );
        assert_eq!(
            source(NodeAccessPlan::PointIds {
                ids: ids(vec![1, 2, 3])
            })
            .hard_cardinality_upper_bound(),
            Some(3)
        );
        assert_eq!(
            source(NodeAccessPlan::EqualityIndex {
                index: catalog::NodeEqualityIndexMeta::try_new("user_email")
                    .unwrap()
                    .with_uniqueness(catalog::IndexUniqueness::Unique),
                key: catalog::ScopedPropertyKey::try_new("User", "email").unwrap(),
                value: equality_value(),
            })
            .hard_cardinality_upper_bound(),
            Some(1)
        );
        assert_eq!(
            source(vector_search(literal_limit(4))).hard_cardinality_upper_bound(),
            Some(4)
        );
    }

    #[test]
    fn node_source_unique_equality_bound_depends_on_lookup_value() {
        let unique = |value| {
            source(NodeAccessPlan::EqualityIndex {
                index: catalog::NodeEqualityIndexMeta::try_new("user_email")
                    .unwrap()
                    .with_uniqueness(catalog::IndexUniqueness::Unique),
                key: catalog::ScopedPropertyKey::try_new("User", "email").unwrap(),
                value,
            })
            .hard_cardinality_upper_bound()
        };
        let literal =
            |value| ir::IndexValue::Literal(ir::SecondaryIndexLiteral::new(value).unwrap());
        let param = || ir::NonEmptyString::new("email").unwrap();

        assert_eq!(unique(literal(PropertyValue::F64(f64::NAN))), Some(0));
        // Null equality is an authoritative scan of every owner lacking the
        // property, and a runtime parameter can bind null or many values.
        assert_eq!(unique(literal(PropertyValue::Null)), None);
        assert_eq!(unique(ir::IndexValue::Param(param())), None);
        assert_eq!(
            unique(ir::IndexValue::ParamSet(ir::RuntimeEqualitySet::new(
                param(),
                NonZeroUsize::new(64).unwrap(),
            ))),
            None
        );
    }

    #[test]
    fn node_source_hard_cardinality_upper_bound_preserves_unknown_sources() {
        let dynamic_limit = ir::SearchLimitPlan::Expr(
            ir::SearchLimitExprPlan::new(helix_ast::expr::Expr::param("k")).unwrap(),
        );

        assert_eq!(
            source(NodeAccessPlan::EqualityIndex {
                index: catalog::NodeEqualityIndexMeta::try_new("user_email").unwrap(),
                key: catalog::ScopedPropertyKey::try_new("User", "email").unwrap(),
                value: equality_value(),
            })
            .hard_cardinality_upper_bound(),
            None
        );
        assert_eq!(
            source(vector_search(dynamic_limit)).hard_cardinality_upper_bound(),
            None
        );
        assert_eq!(
            source(NodeAccessPlan::LabelScan {
                label: ir::NonEmptyString::new("User").unwrap()
            })
            .hard_cardinality_upper_bound(),
            None
        );
    }

    #[test]
    fn node_source_hard_cardinality_upper_bound_composes_sets() {
        let two = source(NodeAccessPlan::PointIds {
            ids: ids(vec![1, 2]),
        });
        let one = source(vector_search(literal_limit(1)));
        let scan = source(NodeAccessPlan::AllScan);

        assert_eq!(
            source(NodeAccessPlan::Intersect(ir::AtLeast::<_, 2>::from_pair(
                two.clone(),
                scan.clone(),
            )))
            .hard_cardinality_upper_bound(),
            Some(2)
        );
        assert_eq!(
            source(NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
                two.clone(),
                one,
            )))
            .hard_cardinality_upper_bound(),
            Some(3)
        );
        assert_eq!(
            source(NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
                two, scan,
            )))
            .hard_cardinality_upper_bound(),
            None
        );
    }

    #[test]
    fn node_source_set_canonicalization_candidates_track_rewrite_shapes() {
        let user = label_scan("User");
        let duplicate = source(NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
            user.clone(),
            user.clone(),
        )));
        let nested = source(NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
            user.clone(),
            source(NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
                label_scan("Account"),
                label_scan("Org"),
            ))),
        )));
        let empty_intersection = source(NodeAccessPlan::Intersect(ir::AtLeast::<_, 2>::from_pair(
            source(NodeAccessPlan::Empty),
            user.clone(),
        )));
        let ordinary = source(NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
            user,
            label_scan("Account"),
        )));

        assert!(duplicate.has_set_canonicalization_candidate());
        assert!(nested.has_set_canonicalization_candidate());
        assert!(empty_intersection.has_set_canonicalization_candidate());
        assert!(!ordinary.has_set_canonicalization_candidate());
        assert!(!source(NodeAccessPlan::AllScan).has_set_canonicalization_candidate());
    }

    #[test]
    fn node_source_subsumption_candidates_use_source_partial_order() {
        let all = source(NodeAccessPlan::AllScan);
        let label = label_scan("User");
        let equality = source(NodeAccessPlan::EqualityIndex {
            index: catalog::NodeEqualityIndexMeta::try_new("user_email").unwrap(),
            key: catalog::ScopedPropertyKey::try_new("User", "email").unwrap(),
            value: equality_value(),
        });
        let union = source(NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
            all.clone(),
            label.clone(),
        )));
        let intersection = source(NodeAccessPlan::Intersect(ir::AtLeast::<_, 2>::from_pair(
            label.clone(),
            equality.clone(),
        )));
        let ordinary = source(NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair(
            label_scan("User"),
            label_scan("Account"),
        )));

        assert!(all.subsumes(&label));
        assert!(label.subsumes(&equality));
        assert!(union.has_set_subsumption_candidate());
        assert!(intersection.has_set_subsumption_candidate());
        assert!(!ordinary.has_set_subsumption_candidate());
    }

    /// Sets wider than the digest threshold find the same candidates.
    #[test]
    fn wide_sets_find_duplicate_and_structural_subsumption_candidates() {
        let lookup = |value: PropertyValue| {
            source(NodeAccessPlan::EqualityIndex {
                index: catalog::NodeEqualityIndexMeta::try_new("user_email").unwrap(),
                key: catalog::ScopedPropertyKey::try_new("User", "email").unwrap(),
                value: ir::IndexValue::Literal(ir::SecondaryIndexLiteral::new(value).unwrap()),
            })
        };
        let email = |value: i64| lookup(PropertyValue::I64(value));
        let distinct = (0..12).map(email).collect::<Vec<_>>();
        let set = |sources: Vec<NodeAccessSourcePlan>| {
            let union = source(NodeAccessPlan::Union(
                ir::AtLeast::<_, 2>::try_from_vec(sources.clone()).unwrap(),
            ));
            let intersection = source(NodeAccessPlan::Intersect(
                ir::AtLeast::<_, 2>::try_from_vec(sources).unwrap(),
            ));
            (
                union.has_set_subsumption_candidate(),
                intersection.has_set_subsumption_candidate(),
            )
        };

        assert_eq!(set(distinct.clone()), (false, false));
        let duplicated = [distinct.clone(), vec![email(5)]].concat();
        assert_eq!(set(duplicated), (true, true));
        let covered = [distinct.clone(), vec![label_scan("User")]].concat();
        assert_eq!(set(covered), (true, true));
        // `==` treats the two zeros as equal, though their bits differ.
        let signed_zeros = [
            distinct,
            vec![
                lookup(PropertyValue::F64(0.0)),
                lookup(PropertyValue::F64(-0.0)),
            ],
        ]
        .concat();
        assert_eq!(set(signed_zeros), (true, true));
    }
}
