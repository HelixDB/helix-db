//! Access-family optimizer rules.
//!
//! This facade wires the access rule family. Concrete rule wrappers live next
//! to the proof helpers and physical contracts they depend on, so each module
//! owns one narrow optimizer contract boundary.

mod filter;
mod order;
mod path;
mod pipeline;
mod sets;
mod sources;
mod window;

pub(in crate::rules) use self::filter::{
    access_filter_alternatives, index_access_filter, label_domain_has_candidate,
    AccessFilterRewrite,
};
pub(crate) use self::filter::{
    missing_index_candidates, with_index_rewrite_cache, CandidateIndexKind,
};
pub(in crate::rules) use self::pipeline::required_filter_rewrite_pending;
#[cfg(test)]
pub(in crate::rules) use self::pipeline::{membership_rewrite, source_index_rewrite};
pub(in crate::rules) use self::sets::{
    access_path_has_contradiction_candidate as access_path_has_contradiction_proof_candidate,
    access_path_has_equality_range_intersection_candidate as access_path_has_equality_range_intersection_proof_candidate,
    access_path_has_equality_range_union_candidate as access_path_has_equality_range_union_proof_candidate,
    access_path_has_range_intersection_candidate as access_path_has_range_intersection_proof_candidate,
};
pub use self::{
    filter::{
        AccessFilterImplementationRule, AccessFilterIndexRule, AccessFilterSimplificationRule,
    },
    order::{
        AccessDistinctImplementationRule, AccessDistinctRule, AccessOrderImplementationRule,
        AccessOrderRangeDirectionRule, AccessOrderRule,
    },
    path::AccessPathImplementationRule,
    pipeline::{
        AccessPipelineFilterRule, AccessPipelineImplementationRule,
        AccessPipelineMembershipFilterRule, AccessPipelineOrderRule,
        AccessPipelineSimplificationRule, AccessSourceIndexFilterRule,
    },
    sets::{
        AccessContradictionRule, AccessEqualityRangeIntersectionRule, AccessEqualityRangeUnionRule,
        AccessRangeIntersectionRule, AccessSetSimplificationRule, AccessSubsumptionRule,
    },
    window::{AccessWindowImplementationRule, AccessWindowRule},
};

pub(in crate::rules) use order::{
    access_distinct_is_noop, access_order_satisfaction, rewrite_access_order_range_direction,
    AccessOrderRangeDirectionRewrite, AccessOrderSatisfaction,
};
