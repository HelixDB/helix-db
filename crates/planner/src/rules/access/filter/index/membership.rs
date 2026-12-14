//! Row-preserving index membership for filters inside node streams.
//!
//! A filter that follows an expansion cannot become an index access path, but
//! the same catalog index can still decide the predicate for every node of
//! the indexed label. This module derives that membership set without an
//! access path. Conjuncts the set cannot decide stay in the membership's
//! fused residual, which only set matches evaluate, so no separate filter
//! reads the records again.

use super::node::NodeIndexFamily;
use super::shared;
use crate::{analysis, catalog, context, ir};

/// Rewrite a node-stream filter predicate into index membership.
///
/// Label-scoped predicates try only their label. Unscoped predicates try every
/// node label with a catalog index, and use an index set only when exactly
/// one label's index answers the predicate or one of its conjuncts: an
/// expansion's target label is unknown, so with two answering labels any
/// choice may decide none of the stream's rows. Null equality needs an
/// authoritative scan and range conjuncts verify the whole label range, so
/// both stay in the residual.
///
/// Without such an index set, a predicate whose conjuncts constrain `$label`
/// to a finite domain (a label-only filter, a label-scoped but unindexed
/// filter, or an ambiguous unscoped one with a label conjunct) is decided by
/// the `$label` bitmaps of that domain, within the union branch limit, and
/// keeps its other conjuncts as the residual.
///
/// `$label` is always indexed by its bitmaps, so a label conjunct is never
/// decided by reading records, even when no property index answers the rest.
/// The cost is that membership reads whole sets: a short stream over a huge
/// label, such as `.out().where($label == "X").limit(1)` from a node with
/// three neighbours, decodes the label's full bitmap where a per-row filter
/// would read three records, and an `Evaluate` policy also decodes the
/// label bitmap of its index set. The executor resolves each set once per
/// request state and reads the bitmaps of a label domain concurrently.
pub(in crate::rules) fn index_membership_filter(
    predicate: &ir::PredicatePlan,
    indexes: &catalog::IndexCatalogSnapshot,
    planner_limits: &context::PlannerLimits,
) -> Option<ir::NodeIndexMembershipPlan> {
    let Ok(analysis::PrunedPredicate::Feasible { predicate, label }) =
        analysis::prune_borrowed(predicate.as_ref())
    else {
        return None;
    };
    let labels = match label {
        analysis::FeasibleLabelScope::Scoped(label) => vec![label],
        analysis::FeasibleLabelScope::Unscoped => indexes
            .node_eq
            .keys()
            .map(|key| &key.label)
            .chain(indexes.node_range.keys().map(|key| &key.label))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .cloned()
            .collect(),
    };
    let mut rewrites = labels.iter().filter_map(|label| {
        full_membership(&predicate, label, indexes, planner_limits)
            .or_else(|| partial_membership(&predicate, label, indexes, planner_limits))
    });
    match (rewrites.next(), rewrites.next()) {
        (Some(rewrite), None) => Some(rewrite),
        (None, _) | (Some(_), Some(_)) => label_membership(&predicate, planner_limits),
    }
}

fn full_membership(
    predicate: &helix_ast::expr::Predicate,
    label: &ir::NonEmptyString,
    indexes: &catalog::IndexCatalogSnapshot,
    planner_limits: &context::PlannerLimits,
) -> Option<ir::NodeIndexMembershipPlan> {
    let set = shared::predicate_index_source::<NodeIndexFamily>(
        predicate,
        label,
        indexes,
        planner_limits,
    )
    .ok()?;
    let predicate = ir::PredicatePlan::new(predicate.clone()).ok()?;
    ir::NodeIndexMembershipPlan::new(set, predicate, None).ok()
}

fn partial_membership(
    predicate: &helix_ast::expr::Predicate,
    label: &ir::NonEmptyString,
    indexes: &catalog::IndexCatalogSnapshot,
    planner_limits: &context::PlannerLimits,
) -> Option<ir::NodeIndexMembershipPlan> {
    let split = shared::conjunct_index_split::<NodeIndexFamily>(
        predicate,
        label,
        indexes,
        planner_limits,
        |set, conjunct| {
            ir::PredicatePlan::new(conjunct.clone()).is_ok_and(|conjunct| {
                ir::NodeIndexMembershipPlan::new(set.clone(), conjunct, None).is_ok()
            })
        },
    )
    .ok()?;
    let predicate = ir::PredicatePlan::new(predicate.clone()).ok()?;
    ir::NodeIndexMembershipPlan::new(
        split.source,
        predicate,
        shared::conjunction_plan(split.residual),
    )
    .ok()
}

/// `$label` bitmap membership over the finite label domain of the label
/// conjuncts of `predicate`, with its other conjuncts as the residual.
///
/// A domain wider than the union branch limit keeps the per-row filter, the
/// same bound a label-domain access path obeys.
fn label_membership(
    predicate: &helix_ast::expr::Predicate,
    planner_limits: &context::PlannerLimits,
) -> Option<ir::NodeIndexMembershipPlan> {
    let (domain, residual) = analysis::conjunctive_label_domain(predicate)?;
    let within_limit = match (&domain, planner_limits.max_index_union_branches) {
        (
            analysis::FiniteLabelDomain::Many(labels),
            context::IndexUnionBranchLimit::Limited(limit),
        ) => labels.len() <= limit.get(),
        (analysis::FiniteLabelDomain::Many(_), context::IndexUnionBranchLimit::Disabled) => false,
        (analysis::FiniteLabelDomain::Empty | analysis::FiniteLabelDomain::One(_), _) => true,
    };
    if !within_limit {
        return None;
    }
    let residual = residual.map(ir::PredicatePlan::new).transpose().ok()?;
    ir::NodeIndexMembershipPlan::labels(ir::PredicatePlan::new(predicate.clone()).ok()?, residual)
        .ok()
}

#[cfg(test)]
mod tests;
