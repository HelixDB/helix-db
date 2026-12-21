//! Stream-pipeline operator payloads.
//!
//! Pipeline operators carry executable payloads directly. That keeps composed
//! streams concrete and makes state-writing variable barriers explicit instead
//! of hiding them in payload-free physical nodes.

use serde::{Deserialize, Serialize};

use crate::logical::variables::{PureStreamVariableOp, StreamVariableWriteOp};
use crate::{ir, properties};

use super::super::AccessWindowRange;

/// Stream operator inside an access-backed or root-backed pipeline.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamPipelineOp {
    /// Residual predicate filter.
    Filter {
        /// Predicate.
        predicate: ir::PredicatePlan,
    },
    /// Row-preserving secondary-index membership filter over node rows.
    IndexMembership {
        /// Validated membership set and the predicate it decides.
        plan: Box<ir::NodeIndexMembershipPlan>,
    },
    /// Composed static stream window.
    Window {
        /// Window.
        window: AccessWindowRange,
    },
    /// Dynamic or uncomposed stream limit.
    Limit {
        /// Bound.
        count: ir::StreamBoundPlan,
    },
    /// Dynamic or uncomposed stream skip.
    Skip {
        /// Bound.
        count: ir::StreamBoundPlan,
    },
    /// Dynamic or uncomposed stream range.
    Range {
        /// Range.
        range: ir::StreamRangePlan,
    },
    /// Explicit ordering request.
    Order {
        /// Required order.
        ordering: ir::OrderKeys,
    },
    /// Graph expansion.
    Expand {
        /// Expansion plan.
        plan: ir::ExpandPlan,
    },
    /// Vector ranking restricted to the exact current stream.
    VectorSearch {
        /// Node- or edge-bound search plan.
        plan: Box<ir::RestrictedVectorSearchPlan>,
    },
    /// BM25 ranking restricted to the exact current stream.
    TextSearch {
        /// Node- or edge-bound search plan.
        plan: Box<ir::RestrictedTextSearchPlan>,
    },
    /// Reciprocal rank fusion of one vector and one BM25 ranking, both
    /// restricted to the exact current stream.
    HybridSearch {
        /// Node- or edge-bound hybrid search plan.
        plan: Box<ir::RestrictedHybridSearchPlan>,
    },
    /// Row-preserving exact-text or regex filter that annotates kept rows
    /// with `$match_count` and `$matches`.
    Grep {
        /// Grep plan.
        plan: Box<ir::GrepPlan>,
    },
    /// Side-effect-free stream variable operation.
    Variable {
        /// Variable operation.
        op: PureStreamVariableOp,
    },
    /// State-writing stream variable operation.
    VariableWrite {
        /// Variable operation.
        op: StreamVariableWriteOp,
    },
    /// Stream deduplication.
    Distinct,
}

/// Stream-pipeline operator family used by fine-grained rule scheduling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamPipelineOpKind {
    /// `StreamPipelineOp::Filter`.
    Filter,
    /// `StreamPipelineOp::IndexMembership`.
    IndexMembership,
    /// `StreamPipelineOp::Window`.
    Window,
    /// `StreamPipelineOp::Limit`.
    Limit,
    /// `StreamPipelineOp::Skip`.
    Skip,
    /// `StreamPipelineOp::Range`.
    Range,
    /// `StreamPipelineOp::Order`.
    Order,
    /// `StreamPipelineOp::Expand`.
    Expand,
    /// `StreamPipelineOp::VectorSearch`.
    VectorSearch,
    /// `StreamPipelineOp::TextSearch`.
    TextSearch,
    /// `StreamPipelineOp::HybridSearch`.
    HybridSearch,
    /// `StreamPipelineOp::Grep`.
    Grep,
    /// `StreamPipelineOp::Variable`.
    Variable,
    /// `StreamPipelineOp::VariableWrite`.
    VariableWrite,
    /// `StreamPipelineOp::Distinct`.
    Distinct,
}

impl StreamPipelineOpKind {
    /// All stream-pipeline operator families.
    pub const ALL: [Self; 15] = [
        Self::Filter,
        Self::IndexMembership,
        Self::Window,
        Self::Limit,
        Self::Skip,
        Self::Range,
        Self::Order,
        Self::Expand,
        Self::VectorSearch,
        Self::TextSearch,
        Self::HybridSearch,
        Self::Grep,
        Self::Variable,
        Self::VariableWrite,
        Self::Distinct,
    ];
}

impl StreamPipelineOp {
    /// Return this stream-pipeline operator family.
    pub const fn kind(&self) -> StreamPipelineOpKind {
        match self {
            Self::Filter { .. } => StreamPipelineOpKind::Filter,
            Self::IndexMembership { .. } => StreamPipelineOpKind::IndexMembership,
            Self::Window { .. } => StreamPipelineOpKind::Window,
            Self::Limit { .. } => StreamPipelineOpKind::Limit,
            Self::Skip { .. } => StreamPipelineOpKind::Skip,
            Self::Range { .. } => StreamPipelineOpKind::Range,
            Self::Order { .. } => StreamPipelineOpKind::Order,
            Self::Expand { .. } => StreamPipelineOpKind::Expand,
            Self::VectorSearch { .. } => StreamPipelineOpKind::VectorSearch,
            Self::TextSearch { .. } => StreamPipelineOpKind::TextSearch,
            Self::HybridSearch { .. } => StreamPipelineOpKind::HybridSearch,
            Self::Grep { .. } => StreamPipelineOpKind::Grep,
            Self::Variable { .. } => StreamPipelineOpKind::Variable,
            Self::VariableWrite { .. } => StreamPipelineOpKind::VariableWrite,
            Self::Distinct => StreamPipelineOpKind::Distinct,
        }
    }

    /// Effect introduced by this pipeline operator.
    pub const fn effect(&self) -> properties::EffectKind {
        match self {
            // Grep adds row annotations a later filter may read, so filters
            // must not commute across it.
            Self::VectorSearch { .. }
            | Self::TextSearch { .. }
            | Self::HybridSearch { .. }
            | Self::Grep { .. } => properties::EffectKind::OrderSensitive,
            Self::VariableWrite { .. } => properties::EffectKind::Barrier,
            Self::Filter { .. }
            | Self::IndexMembership { .. }
            | Self::Window { .. }
            | Self::Limit { .. }
            | Self::Skip { .. }
            | Self::Range { .. }
            | Self::Order { .. }
            | Self::Expand { .. }
            | Self::Variable { .. }
            | Self::Distinct => properties::EffectKind::Pure,
        }
    }

    /// Whether a count takes this operator into its window when only such
    /// operators follow it: a window, `limit`, `skip` or `range` cuts the
    /// rows to a number of them, and `orderBy` keeps them all, so the order
    /// they arrive in does not change how many are counted. The count
    /// terminal and the count rule read a pipeline's trailing window from
    /// this alone, so they agree on where it starts.
    ///
    /// ```
    /// use helix_planner::ir::StreamBoundPlan;
    /// use helix_planner::logical::StreamPipelineOp;
    ///
    /// let limit = StreamPipelineOp::Limit {
    ///     count: StreamBoundPlan::Literal(2),
    /// };
    /// assert!(limit.ends_as_count_window());
    /// assert!(!StreamPipelineOp::Distinct.ends_as_count_window());
    /// ```
    pub const fn ends_as_count_window(&self) -> bool {
        match self {
            Self::Window { .. }
            | Self::Limit { .. }
            | Self::Skip { .. }
            | Self::Range { .. }
            | Self::Order { .. } => true,
            Self::Filter { .. }
            | Self::IndexMembership { .. }
            | Self::Expand { .. }
            | Self::VectorSearch { .. }
            | Self::TextSearch { .. }
            | Self::HybridSearch { .. }
            | Self::Grep { .. }
            | Self::Variable { .. }
            | Self::VariableWrite { .. }
            | Self::Distinct => false,
        }
    }

    /// What this operator does to the rows that reach it.
    ///
    /// Rewrites that move an operator across another, such as a filter
    /// hoisted towards the source or an order satisfied by the access path,
    /// decide from this alone, so they agree on which steps they can see
    /// through.
    ///
    /// ```
    /// use helix_planner::ir::NonEmptyString;
    /// use helix_planner::logical::{PureStreamVariableOp, StreamPipelineOp, StreamRowEffect};
    ///
    /// let bind = StreamPipelineOp::Variable {
    ///     op: PureStreamVariableOp::Bind(NonEmptyString::new("u").unwrap()),
    /// };
    /// assert_eq!(StreamPipelineOp::Distinct.row_effect(), StreamRowEffect::Deduplicates);
    /// assert_eq!(bind.row_effect(), StreamRowEffect::Binds);
    /// ```
    pub const fn row_effect(&self) -> StreamRowEffect {
        match self {
            Self::Filter { .. } | Self::IndexMembership { .. } => StreamRowEffect::Retains,
            Self::Variable { op } => match op {
                PureStreamVariableOp::Within(_) | PureStreamVariableOp::Without(_) => {
                    StreamRowEffect::Retains
                }
                PureStreamVariableOp::Bind(_) => StreamRowEffect::Binds,
                PureStreamVariableOp::Select(_) | PureStreamVariableOp::Inject(_) => {
                    StreamRowEffect::Opaque
                }
            },
            Self::Distinct => StreamRowEffect::Deduplicates,
            Self::Order { .. } => StreamRowEffect::Reorders,
            // Windows depend on position, expansions change the element,
            // searches rank and annotate rows, grep annotates them, and
            // `as`/`store` capture the stream at this point.
            Self::Window { .. }
            | Self::Limit { .. }
            | Self::Skip { .. }
            | Self::Range { .. }
            | Self::Expand { .. }
            | Self::VectorSearch { .. }
            | Self::TextSearch { .. }
            | Self::HybridSearch { .. }
            | Self::Grep { .. }
            | Self::VariableWrite { .. } => StreamRowEffect::Opaque,
        }
    }

    /// Whether a filter on `predicate` written directly after this operator
    /// keeps exactly the same rows, in the same order, when it runs first.
    ///
    /// True across a reorder (the executor's sort is stable and a predicate
    /// reads one row), across a binding (a predicate cannot read bindings),
    /// and across a distinct when the predicate reads no row annotation, so
    /// every row of one element gets the same answer. A filter never crosses
    /// another filtering step: it merges with a plain filter there instead.
    ///
    /// ```
    /// use helix_ast::expr::Predicate;
    /// use helix_planner::ir::PredicatePlan;
    /// use helix_planner::logical::StreamPipelineOp;
    ///
    /// let tenant = PredicatePlan::new(Predicate::eq("tenant", "a")).unwrap();
    /// let score = PredicatePlan::new(Predicate::gt("$score", 1.0)).unwrap();
    /// assert!(StreamPipelineOp::Distinct.filter_runs_first(&tenant));
    /// assert!(!StreamPipelineOp::Distinct.filter_runs_first(&score));
    /// ```
    pub fn filter_runs_first(&self, predicate: &ir::PredicatePlan) -> bool {
        match self.row_effect() {
            StreamRowEffect::Reorders | StreamRowEffect::Binds => true,
            StreamRowEffect::Deduplicates => !predicate.reads_row_annotation(),
            StreamRowEffect::Retains | StreamRowEffect::Opaque => false,
        }
    }
}

/// What a stream operator does to the rows that reach it; see
/// [`StreamPipelineOp::row_effect`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamRowEffect {
    /// Keeps or drops each row on its own, in input order: filters, index
    /// membership, `within` and `without`.
    Retains,
    /// Passes every row through in order, adding a row binding that no
    /// predicate can read: `bind`.
    Binds,
    /// Keeps the first row of each element, in input order: `dedup`.
    Deduplicates,
    /// Keeps every row and sorts them: `orderBy`.
    Reorders,
    /// Anything a moved operator cannot see through.
    Opaque,
}

#[cfg(test)]
mod tests {
    use helix_ast::expr::Predicate;

    use super::*;

    fn variable(name: &'static str) -> ir::NonEmptyString {
        ir::NonEmptyString::new(name).unwrap()
    }

    #[test]
    fn kind_classifies_every_stream_pipeline_variant() {
        let variants = [
            StreamPipelineOp::Filter {
                predicate: ir::PredicatePlan::new(Predicate::eq("active", true)).unwrap(),
            },
            StreamPipelineOp::IndexMembership {
                plan: Box::new(
                    ir::NodeIndexMembershipPlan::new(
                        ir::NodeAccessSourcePlan::new(ir::NodeAccessPlan::EqualityIndex {
                            index: crate::catalog::NodeEqualityIndexMeta::try_new("item_kind")
                                .unwrap(),
                            key: crate::catalog::ScopedPropertyKey::try_new("Item", "kind")
                                .unwrap(),
                            value: ir::IndexValue::Literal(
                                ir::SecondaryIndexLiteral::new("B".into()).unwrap(),
                            ),
                        })
                        .unwrap(),
                        ir::PredicatePlan::new(Predicate::eq("kind", "B")).unwrap(),
                        None,
                    )
                    .unwrap(),
                ),
            },
            StreamPipelineOp::Window {
                window: AccessWindowRange::new(1, Some(3)).unwrap(),
            },
            StreamPipelineOp::Limit {
                count: ir::StreamBoundPlan::Literal(2),
            },
            StreamPipelineOp::Skip {
                count: ir::StreamBoundPlan::Literal(2),
            },
            StreamPipelineOp::Range {
                range: ir::StreamRangePlan::Literal(ir::StreamLiteralRange::new(1, 3).unwrap()),
            },
            StreamPipelineOp::Order {
                ordering: ir::OrderKeys::from(ir::OrderKey {
                    property: variable("age"),
                    order: helix_ast::traversal::Order::Asc,
                }),
            },
            StreamPipelineOp::Expand {
                plan: ir::ExpandPlan {
                    direction: ir::ExpandDirection::Out,
                    output: ir::ExpandOutput::Nodes,
                    label: ir::ExpandLabelPlan::Any,
                },
            },
            StreamPipelineOp::VectorSearch {
                plan: Box::new(ir::RestrictedVectorSearchPlan::Nodes {
                    key: crate::catalog::NodeSearchIndexKey::try_new("Doc", "embedding").unwrap(),
                    index: ir::SearchIndexPlan {
                        index_id: variable("idx"),
                        tenant: ir::SearchTenantPlan::Unscoped,
                    },
                    query_vector: ir::VectorQueryInputPlan::new(
                        helix_ast::value::PropertyInput::from(vec![1.0_f32]),
                    )
                    .unwrap(),
                    k: ir::SearchLimitPlan::Literal(std::num::NonZeroUsize::MIN),
                }),
            },
            variants_text_search(),
            variants_hybrid_search(),
            StreamPipelineOp::Grep {
                plan: Box::new(
                    ir::GrepPlan::new(
                        crate::catalog::ElementKind::Node,
                        "Paragraph",
                        "text",
                        &helix_ast::grep::GrepPattern::regex("a+"),
                    )
                    .unwrap(),
                ),
            },
            StreamPipelineOp::Variable {
                op: PureStreamVariableOp::Bind(variable("row")),
            },
            StreamPipelineOp::VariableWrite {
                op: StreamVariableWriteOp::Store(variable("rows")),
            },
            StreamPipelineOp::Distinct,
        ];

        let effects = variants.clone().map(|op| op.row_effect());
        let kinds = variants.map(|op| op.kind());

        assert_eq!(kinds, StreamPipelineOpKind::ALL);
        assert_eq!(
            effects,
            [
                StreamRowEffect::Retains,
                StreamRowEffect::Retains,
                StreamRowEffect::Opaque,
                StreamRowEffect::Opaque,
                StreamRowEffect::Opaque,
                StreamRowEffect::Opaque,
                StreamRowEffect::Reorders,
                StreamRowEffect::Opaque,
                StreamRowEffect::Opaque,
                StreamRowEffect::Opaque,
                StreamRowEffect::Opaque,
                StreamRowEffect::Opaque,
                StreamRowEffect::Binds,
                StreamRowEffect::Opaque,
                StreamRowEffect::Deduplicates,
            ]
        );
    }

    #[test]
    fn variable_row_effects_split_set_filters_from_stream_replacements() {
        let effect = |op| StreamPipelineOp::Variable { op }.row_effect();
        assert_eq!(
            effect(PureStreamVariableOp::Within(variable("v"))),
            StreamRowEffect::Retains
        );
        assert_eq!(
            effect(PureStreamVariableOp::Without(variable("v"))),
            StreamRowEffect::Retains
        );
        assert_eq!(
            effect(PureStreamVariableOp::Select(variable("v"))),
            StreamRowEffect::Opaque
        );
        assert_eq!(
            effect(PureStreamVariableOp::Inject(variable("v"))),
            StreamRowEffect::Opaque
        );
        assert_eq!(
            StreamPipelineOp::VariableWrite {
                op: StreamVariableWriteOp::As(variable("v")),
            }
            .row_effect(),
            StreamRowEffect::Opaque
        );
    }

    #[test]
    fn search_is_order_sensitive_and_variable_write_is_a_barrier() {
        let pure_ops = [
            StreamPipelineOp::Limit {
                count: ir::StreamBoundPlan::Literal(1),
            },
            StreamPipelineOp::Variable {
                op: PureStreamVariableOp::Bind(variable("row")),
            },
            StreamPipelineOp::Distinct,
        ];

        assert!(pure_ops
            .iter()
            .all(|op| op.effect() == properties::EffectKind::Pure));
        assert_eq!(
            variants_vector_search().effect(),
            properties::EffectKind::OrderSensitive
        );
        assert_eq!(
            variants_text_search().effect(),
            properties::EffectKind::OrderSensitive
        );
        assert_eq!(
            variants_hybrid_search().effect(),
            properties::EffectKind::OrderSensitive
        );
        assert_eq!(
            StreamPipelineOp::VariableWrite {
                op: StreamVariableWriteOp::As(variable("rows")),
            }
            .effect(),
            properties::EffectKind::Barrier
        );
    }

    fn variants_vector_search() -> StreamPipelineOp {
        StreamPipelineOp::VectorSearch {
            plan: Box::new(ir::RestrictedVectorSearchPlan::Nodes {
                key: crate::catalog::NodeSearchIndexKey::try_new("Doc", "embedding").unwrap(),
                index: ir::SearchIndexPlan {
                    index_id: variable("idx"),
                    tenant: ir::SearchTenantPlan::Unscoped,
                },
                query_vector: ir::VectorQueryInputPlan::new(helix_ast::value::PropertyInput::from(
                    vec![1.0_f32],
                ))
                .unwrap(),
                k: ir::SearchLimitPlan::Literal(std::num::NonZeroUsize::MIN),
            }),
        }
    }

    fn variants_text_search() -> StreamPipelineOp {
        StreamPipelineOp::TextSearch {
            plan: Box::new(ir::RestrictedTextSearchPlan::Nodes {
                key: crate::catalog::NodeSearchIndexKey::try_new("Doc", "body").unwrap(),
                index: ir::SearchIndexPlan {
                    index_id: variable("idx"),
                    tenant: ir::SearchTenantPlan::Unscoped,
                },
                query_text: ir::TextQueryInputPlan::new(helix_ast::value::PropertyInput::from(
                    "needle",
                ))
                .unwrap(),
                k: ir::SearchLimitPlan::Literal(std::num::NonZeroUsize::MIN),
            }),
        }
    }

    fn variants_hybrid_search() -> StreamPipelineOp {
        let limit = || ir::SearchLimitPlan::Literal(std::num::NonZeroUsize::MIN);
        StreamPipelineOp::HybridSearch {
            plan: Box::new(ir::RestrictedHybridSearchPlan::Nodes(
                ir::HybridSearchPlan::doc_for_tests(limit(), limit(), limit()),
            )),
        }
    }
}
