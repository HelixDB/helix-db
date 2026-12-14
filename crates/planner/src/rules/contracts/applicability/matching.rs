//! Test-side reference interpretation of rule applicability contracts.
//!
//! Production routing does not call this matcher: schedule compilation and
//! request-time routing live in `optimizer/driver/schedule/{compile,routing}.rs`.
//! Tests use it as an oracle for what each applicability contract admits.

use super::{candidates, RuleApplicability, REQUIRED_STREAM_FILTER_KINDS};
use crate::logical;

impl RuleApplicability {
    /// True when a rule with this applicability may inspect `expr`.
    pub fn matches(&self, expr: &logical::LogicalExpr) -> bool {
        match self {
            Self::Any => true,
            Self::LogicalKinds(kinds) => kinds.contains(expr.kind()),
            Self::PureOpKinds(kinds) => match expr {
                logical::LogicalExpr::Pure(op) => kinds.contains(op.kind()),
                _ => false,
            },
            Self::PurePipelineLocalSimplification => match expr {
                logical::LogicalExpr::PurePipeline(pipeline) => {
                    pipeline.has_local_simplification_candidate()
                }
                _ => false,
            },
            Self::PurePipelineStaticWindowComposition => match expr {
                logical::LogicalExpr::PurePipeline(pipeline) => {
                    pipeline.has_static_window_composition_candidate()
                }
                _ => false,
            },
            Self::AccessPipelineHeadOpKinds(kinds) => match expr {
                logical::LogicalExpr::AccessPipeline(pipeline) => {
                    kinds.contains(pipeline.head_op_kind())
                }
                _ => false,
            },
            Self::AccessPipelineLocalSimplification => match expr {
                logical::LogicalExpr::AccessPipeline(pipeline) => {
                    pipeline.has_local_simplification_candidate()
                }
                _ => false,
            },
            Self::AccessWindowRewriteCandidate => match expr {
                logical::LogicalExpr::AccessWindow(window) => window.has_rewrite_candidate(),
                _ => false,
            },
            Self::AccessFilterSimplificationCandidate => match expr {
                logical::LogicalExpr::AccessFilter(filter) => {
                    candidates::access_filter_has_simplification_candidate(filter)
                }
                _ => false,
            },
            Self::AccessFilterIndexCandidate => match expr {
                logical::LogicalExpr::AccessFilter(filter) => {
                    candidates::access_filter_has_index_candidate(filter)
                }
                _ => false,
            },
            Self::AccessOrderElisionCandidate => match expr {
                logical::LogicalExpr::AccessOrder(order) => order.has_order_elision_candidate(),
                _ => false,
            },
            Self::AccessOrderRangeDirectionCandidate => match expr {
                logical::LogicalExpr::AccessOrder(order) => order.has_range_direction_candidate(),
                _ => false,
            },
            Self::AccessDistinctNoopCandidate => match expr {
                logical::LogicalExpr::AccessDistinct(distinct) => distinct.has_noop_candidate(),
                _ => false,
            },
            Self::AccessSetCanonicalizationCandidate => match expr {
                logical::LogicalExpr::AccessPath(access) => {
                    access.has_set_canonicalization_candidate()
                }
                _ => false,
            },
            Self::AccessSetSubsumptionCandidate => match expr {
                logical::LogicalExpr::AccessPath(access) => access.has_set_subsumption_candidate(),
                _ => false,
            },
            Self::AccessRangeIntersectionCandidate => match expr {
                logical::LogicalExpr::AccessPath(access) => {
                    candidates::access_path_has_range_intersection_candidate(access)
                }
                _ => false,
            },
            Self::AccessEqualityRangeIntersectionCandidate => match expr {
                logical::LogicalExpr::AccessPath(access) => {
                    candidates::access_path_has_equality_range_intersection_candidate(access)
                }
                _ => false,
            },
            Self::AccessEqualityRangeUnionCandidate => match expr {
                logical::LogicalExpr::AccessPath(access) => {
                    candidates::access_path_has_equality_range_union_candidate(access)
                }
                _ => false,
            },
            Self::AccessContradictionCandidate => match expr {
                logical::LogicalExpr::AccessPath(access) => {
                    candidates::access_path_has_contradiction_candidate(access)
                }
                _ => false,
            },
            Self::RootControlFlowEmptyInputCandidate => match expr {
                logical::LogicalExpr::RootBranch(branch) => {
                    candidates::root_branch_has_empty_input(branch)
                }
                logical::LogicalExpr::RootRepeat(repeat) => {
                    candidates::root_repeat_has_empty_input(repeat)
                }
                _ => false,
            },
            Self::RootBranchImplementationCandidate => match expr {
                logical::LogicalExpr::RootBranch(branch) => {
                    !candidates::root_branch_has_empty_input(branch)
                }
                _ => false,
            },
            Self::RootRepeatImplementationCandidate => match expr {
                logical::LogicalExpr::RootRepeat(repeat) => {
                    !candidates::root_repeat_has_empty_input(repeat)
                }
                _ => false,
            },
            Self::AccessSourceKinds(kinds) => match expr {
                logical::LogicalExpr::AccessPath(access) => kinds.contains(access.source_kind()),
                _ => false,
            },
            Self::StreamMembershipCandidate | Self::StreamSourceIndexCandidate => {
                REQUIRED_STREAM_FILTER_KINDS.contains(&expr.kind())
            }
        }
    }
}
