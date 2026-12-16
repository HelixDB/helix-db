//! Catalog-backed access-filter indexing.
//!
//! Static predicate pruning is shared here, while node and edge modules own
//! typed catalog lookup and source-combination contracts.

mod cache;
mod contracts;
mod edge;
mod label_domain;
mod membership;
mod node;
mod point_ids;
mod shared;
mod translate;

use self::contracts::{
    AccessFilterIndexApplication, AccessFilterIndexRejection, PartialIndexFilterApplication,
    PartialIndexFilterRejection,
};
use super::atoms::{access_filter_index_plan, AccessFilterIndexPlanMatch};
use super::AccessFilterRewrite;
use crate::{analysis, catalog, context, ir, logical};

pub(crate) use cache::with_run_cache;
pub(in crate::rules) use label_domain::has_candidate as label_domain_has_candidate;
pub(in crate::rules) use membership::index_membership_filter;

/// Every index rewrite of a source filter: [`required_index_access_filter`],
/// or else the `$label` bitmaps of a finite label domain.
///
/// Both intersect the source with index sets, which emits each element
/// once and keeps no row state, so neither rewrites a source whose rows a
/// filter must keep (see [`logical::AccessPath::must_keep_rows`]): its
/// filter stays row-preserving.
pub(in crate::rules) fn index_access_filter(
    filter: &logical::AccessFilter,
    indexes: &catalog::IndexCatalogSnapshot,
    planner_limits: &context::PlannerLimits,
) -> AccessFilterRewrite {
    required_index_access_filter(filter, indexes, planner_limits).or_else(|| {
        if filter.access().must_keep_rows() {
            return AccessFilterRewrite::NotApplicable;
        }
        let Ok(analysis::PrunedPredicate::Feasible { predicate, .. }) =
            analysis::prune_borrowed(filter.predicate().as_ref())
        else {
            return AccessFilterRewrite::NotApplicable;
        };
        label_domain::rewrite(filter.access(), &predicate, planner_limits)
    })
}

/// The index rewrite a source filter must take because a property index
/// serves at least one of its conjuncts: the full rewrite when indexes answer
/// the whole predicate, otherwise its recursive translation (`AND` into
/// intersection, `OR` into union), in which each branch intersects its
/// index-served conjuncts and keeps only the rest as its own residual. Only a
/// disjunction with a branch no index narrows stays a per-row filter.
///
/// Element-ID tests and unique keys come first. Over a broad source, a
/// top-level conjunct `$id == v` or `$id IN [...]` of integer constants
/// becomes a point read of those IDs, and every other conjunct, with the
/// label the source or predicate requires, its residual (see `point_ids`):
/// the read is bounded by the listed IDs, never by the graph or the label. How
/// many IDs the narrowest test admits decides what it drives before:
///
/// - at most one ID drives before any key or index;
/// - up to [`ir::ElementIds::MAX_POINT_READS_BESIDE_INDEX`] IDs drive when no
///   unique key applies, before any other index;
/// - up to [`ir::ElementIds::MAX_FILTER_POINT_READS`] IDs drive only when no
///   index serves another conjunct, since a selective index may name far
///   fewer records than the list (planner stats carry no estimate of how many
///   an index names, so length alone decides);
/// - a longer list never drives: the index plans below, or the scan, serve
///   the filter with the ID test as residual.
///
/// A unique key otherwise drives. Over a broad source, a top-level conjunct that
/// equates a unique-indexed property with non-null values (a literal, a
/// parameter, or a list of them through `IN` or `OR`) becomes the source, a
/// single value before a list, and every other conjunct its residual, even
/// one an index serves: the key reads at most one candidate per value,
/// whereas another index set may read every matching record of the label (a
/// range scan verifies each record in range). For the same reason a filter
/// over a unique-key source is never intersected with more index sets.
///
/// A filter the source already answers exactly, such as `a == 1` over the
/// `a == 1` equality lookup, is dropped: the result is the unchanged source,
/// never a per-row filter. The label-domain fallback is not part of this
/// contract, because the `$label` bitmaps are no property index.
///
/// The rewrite is idempotent: its residual holds only conjuncts no index
/// answers, or sits over a unique key, so rewriting the output again yields
/// [`AccessFilterRewrite::NotApplicable`].
///
/// A source whose rows a filter must keep is never rewritten: intersecting
/// parameter or variable IDs with an index set would collapse their repeats,
/// and no search row, which carries `$distance` or `$score`, equals an index
/// row. Index membership decides such node filters instead, row by row from
/// the set, keeping every row as it is.
///
/// Within an optimization run each distinct filter is derived once; see
/// [`with_run_cache`].
pub(in crate::rules) fn required_index_access_filter(
    filter: &logical::AccessFilter,
    indexes: &catalog::IndexCatalogSnapshot,
    planner_limits: &context::PlannerLimits,
) -> AccessFilterRewrite {
    cache::cached(filter, indexes, planner_limits, || {
        derive_required_index_access_filter(filter, indexes, planner_limits)
    })
}

fn derive_required_index_access_filter(
    filter: &logical::AccessFilter,
    indexes: &catalog::IndexCatalogSnapshot,
    planner_limits: &context::PlannerLimits,
) -> AccessFilterRewrite {
    if filter.access().must_keep_rows() {
        return AccessFilterRewrite::NotApplicable;
    }
    let pruned = match analysis::prune_borrowed(filter.predicate().as_ref()) {
        Ok(predicate) => predicate,
        Err(_) => return AccessFilterRewrite::NotApplicable,
    };
    let analysis::PrunedPredicate::Feasible { predicate, label } = pruned else {
        return AccessFilterRewrite::NotApplicable;
    };
    let keyed = || match filter.access() {
        logical::AccessPath::Node(path) => partial_index_application_rewrite(
            shared::unique_key_filter::<node::NodeIndexFamily>(
                path,
                &predicate,
                &label,
                indexes,
                planner_limits,
            ),
            |source| logical::AccessPath::Node(logical::NodeAccessPath::new(source)),
            filter.access(),
        ),
        logical::AccessPath::Edge(path) => partial_index_application_rewrite(
            shared::unique_key_filter::<edge::EdgeIndexFamily>(
                path,
                &predicate,
                &label,
                indexes,
                planner_limits,
            ),
            |source| logical::AccessPath::Edge(logical::EdgeAccessPath::new(source)),
            filter.access(),
        ),
    };
    let full = || match filter.access() {
        logical::AccessPath::Node(path) => index_application_rewrite(
            node::index_filter(path, &predicate, &label, indexes, planner_limits),
            logical::AccessPath::Node,
            filter.access(),
        ),
        logical::AccessPath::Edge(path) => index_application_rewrite(
            edge::index_filter(path, &predicate, &label, indexes, planner_limits),
            logical::AccessPath::Edge,
            filter.access(),
        ),
    };
    let partial = || match filter.access() {
        logical::AccessPath::Node(path) => partial_index_application_rewrite(
            translate::translated_index_filter::<node::NodeIndexFamily>(
                path,
                &predicate,
                &label,
                indexes,
                planner_limits,
            ),
            |source| logical::AccessPath::Node(logical::NodeAccessPath::new(source)),
            filter.access(),
        ),
        logical::AccessPath::Edge(path) => partial_index_application_rewrite(
            translate::translated_index_filter::<edge::EdgeIndexFamily>(
                path,
                &predicate,
                &label,
                indexes,
                planner_limits,
            ),
            |source| logical::AccessPath::Edge(logical::EdgeAccessPath::new(source)),
            filter.access(),
        ),
    };
    let point_ids = point_ids::point_id_filter(filter.access(), &predicate, &label);
    let listed = point_ids
        .as_ref()
        .and_then(|application| match application {
            PartialIndexFilterApplication::Rewritten { source, .. } => {
                source.hard_cardinality_upper_bound()
            }
            PartialIndexFilterApplication::NotApplicable(_) => None,
        });
    let ids = || {
        point_ids.map_or(AccessFilterRewrite::NotApplicable, |application| {
            partial_index_application_rewrite(application, |path| path, filter.access())
        })
    };
    match listed {
        // At most one ID reads no more than any key or index.
        Some(0 | 1) => ids().or_else(keyed).or_else(full).or_else(partial),
        // A short list yields to a unique key, which reads one record per
        // value it equates, but reads less than an index set may name.
        Some(rows) if rows <= ir::ElementIds::MAX_POINT_READS_BESIDE_INDEX => {
            keyed().or_else(ids).or_else(full).or_else(partial)
        }
        // A longer list may read far more records than an index serving
        // another conjunct names, so any index drives first.
        _ => keyed().or_else(full).or_else(partial).or_else(ids),
    }
}

/// `unchanged` is the filtered source, kept as the whole result when the
/// source already answers the predicate exactly.
fn index_application_rewrite<T>(
    application: AccessFilterIndexApplication<T>,
    access_path: impl FnOnce(T) -> logical::AccessPath,
    unchanged: &logical::AccessPath,
) -> AccessFilterRewrite {
    match application {
        AccessFilterIndexApplication::Rewritten(path) => {
            AccessFilterRewrite::Rewritten(access_path(path))
        }
        AccessFilterIndexApplication::NotApplicable(
            AccessFilterIndexRejection::SourceUnchanged,
        ) => AccessFilterRewrite::Rewritten(unchanged.clone()),
        AccessFilterIndexApplication::NotApplicable(
            AccessFilterIndexRejection::NoLabel
            | AccessFilterIndexRejection::Predicate(_)
            | AccessFilterIndexRejection::MissingIndex(_)
            | AccessFilterIndexRejection::KeyedSource,
        ) => AccessFilterRewrite::NotApplicable,
    }
}

/// `unchanged` is the filtered source, kept as the whole result when the
/// source already answers every conjunct exactly.
fn partial_index_application_rewrite<T>(
    application: PartialIndexFilterApplication<T>,
    access_path: impl FnOnce(T) -> logical::AccessPath,
    unchanged: &logical::AccessPath,
) -> AccessFilterRewrite {
    match application {
        PartialIndexFilterApplication::Rewritten { source, residual } => {
            let access = access_path(source);
            match residual {
                Some(predicate) => AccessFilterRewrite::RewrittenPipeline(
                    logical::AccessPipeline::new(
                        access,
                        ir::AtLeast::<_, 1>::from_one(logical::StreamPipelineOp::Filter {
                            predicate,
                        }),
                    )
                    .expect("single residual filter is a valid access pipeline"),
                ),
                None => AccessFilterRewrite::Rewritten(access),
            }
        }
        PartialIndexFilterApplication::NotApplicable(
            PartialIndexFilterRejection::SourceUnchanged,
        ) => AccessFilterRewrite::Rewritten(unchanged.clone()),
        PartialIndexFilterApplication::NotApplicable(
            PartialIndexFilterRejection::NoLabel
            | PartialIndexFilterRejection::NotConjunction
            | PartialIndexFilterRejection::NoIndexedConjunct
            | PartialIndexFilterRejection::KeyedSource
            | PartialIndexFilterRejection::NoUniqueKey
            | PartialIndexFilterRejection::ResidualBranchesUnrepresentable,
        ) => AccessFilterRewrite::NotApplicable,
    }
}

fn index_plan(
    predicate: &helix_ast::expr::Predicate,
    label: &crate::ir::NonEmptyString,
    planner_limits: &context::PlannerLimits,
) -> AccessFilterIndexPlanMatch {
    access_filter_index_plan(predicate, label, planner_limits)
}
