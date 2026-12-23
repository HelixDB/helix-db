use crate::{catalog, ir};

pub(in crate::rules::access) fn node_union_from_sources(
    plans: Vec<ir::NodeAccessSourcePlan>,
) -> ir::NodeAccessPlan {
    match access_sources_from_vec(plans) {
        AccessSources::Empty => ir::NodeAccessPlan::Empty,
        AccessSources::One(plan) => ir::NodeAccessPlan::from(plan),
        AccessSources::Many(first, second, rest) => {
            ir::NodeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair_and_rest(first, second, rest))
        }
    }
}

/// The intersection of `plans`, flat and with one range per index key where
/// the bounds combine.
///
/// A nested intersection contributes its children; it was built here, so it
/// is already flat. Range sources on the same index key merge into one range
/// through [`ir::IndexRange::intersect`], at the place of the first, keeping
/// a reverse iteration an ordering chose. So `p >= a AND p < b` reads the one
/// `[a, b)` range instead of intersecting two half-open scans, whichever
/// rewrite built the intersection. Literal bounds no value satisfies at once
/// ([`ir::IndexRange::proven_disjoint`]) make the intersection empty. Bounds
/// that cannot be combined at planning time (two dynamic lower bounds) stay
/// separate sources, exactly as written.
pub(in crate::rules::access) fn node_intersection_from_sources(
    plans: Vec<ir::NodeAccessSourcePlan>,
) -> ir::NodeAccessPlan {
    let Some(plans) = merge_same_key_ranges(
        plans
            .into_iter()
            .flat_map(|plan| match plan.as_ref() {
                ir::NodeAccessPlan::Intersect(children) => children.iter().cloned().collect(),
                _ => vec![plan],
            })
            .collect(),
        |plan| match plan.as_ref() {
            ir::NodeAccessPlan::RangeIndex {
                key,
                range,
                iteration,
                ..
            } => Some((key, range, *iteration)),
            _ => None,
        },
        |plan, range, iteration| match plan.as_ref() {
            ir::NodeAccessPlan::RangeIndex { index, key, .. } => {
                ir::NodeAccessSourcePlan::from_unfiltered(ir::NodeAccessPlan::RangeIndex {
                    iteration,
                    index: index.clone(),
                    key: key.clone(),
                    range,
                })
            }
            _ => unreachable!("only range sources merge"),
        },
    ) else {
        return ir::NodeAccessPlan::Empty;
    };
    match access_sources_from_vec(plans) {
        AccessSources::Empty => ir::NodeAccessPlan::Empty,
        AccessSources::One(plan) => ir::NodeAccessPlan::from(plan),
        AccessSources::Many(first, second, rest) => ir::NodeAccessPlan::Intersect(
            ir::AtLeast::<_, 2>::from_pair_and_rest(first, second, rest),
        ),
    }
}

/// [`node_intersection_from_sources`] for the sources a predicate's
/// conjuncts became, driven by its narrowest range.
///
/// The narrowest range ([`ir::IndexRange::width`], first among equals) moves
/// to the place of the first range, because the first range drives an ordered
/// intersection and bounds the records it reads: a bounded `between` drives
/// before a one-sided bound whichever order the query wrote them in. Only the
/// rewrite of a predicate into index sources ranks. Set rules rebuild
/// intersections an ordering may have arranged, so they keep the order they
/// are given, and a reverse range (only an ordering reverses a scan) keeps
/// its place here too.
pub(in crate::rules::access) fn node_predicate_intersection_from_sources(
    plans: Vec<ir::NodeAccessSourcePlan>,
) -> ir::NodeAccessPlan {
    let plan = node_intersection_from_sources(plans);
    let ir::NodeAccessPlan::Intersect(children) = &plan else {
        return plan;
    };
    ir::NodeAccessPlan::Intersect(
        ir::AtLeast::try_from_vec(narrowest_range_first(
            children.iter().cloned().collect(),
            |source| {
                let ir::NodeAccessPlan::RangeIndex {
                    range, iteration, ..
                } = source.as_ref()
                else {
                    return None;
                };
                Some((range, *iteration))
            },
        ))
        .expect("reordering keeps the intersection's arity"),
    )
}

pub(in crate::rules::access) fn edge_union_from_sources(
    plans: Vec<ir::EdgeAccessSourcePlan>,
) -> ir::EdgeAccessPlan {
    match access_sources_from_vec(plans) {
        AccessSources::Empty => ir::EdgeAccessPlan::Empty,
        AccessSources::One(plan) => ir::EdgeAccessPlan::from(plan),
        AccessSources::Many(first, second, rest) => {
            ir::EdgeAccessPlan::Union(ir::AtLeast::<_, 2>::from_pair_and_rest(first, second, rest))
        }
    }
}

/// The edge counterpart of [`node_intersection_from_sources`].
pub(in crate::rules::access) fn edge_intersection_from_sources(
    plans: Vec<ir::EdgeAccessSourcePlan>,
) -> ir::EdgeAccessPlan {
    let Some(plans) = merge_same_key_ranges(
        plans
            .into_iter()
            .flat_map(|plan| match plan.as_ref() {
                ir::EdgeAccessPlan::Intersect(children) => children.iter().cloned().collect(),
                _ => vec![plan],
            })
            .collect(),
        |plan| match plan.as_ref() {
            ir::EdgeAccessPlan::RangeIndex {
                key,
                range,
                iteration,
                ..
            } => Some((key, range, *iteration)),
            _ => None,
        },
        |plan, range, iteration| match plan.as_ref() {
            ir::EdgeAccessPlan::RangeIndex { index, key, .. } => {
                ir::EdgeAccessSourcePlan::from_unfiltered(ir::EdgeAccessPlan::RangeIndex {
                    iteration,
                    index: index.clone(),
                    key: key.clone(),
                    range,
                })
            }
            _ => unreachable!("only range sources merge"),
        },
    ) else {
        return ir::EdgeAccessPlan::Empty;
    };
    match access_sources_from_vec(plans) {
        AccessSources::Empty => ir::EdgeAccessPlan::Empty,
        AccessSources::One(plan) => ir::EdgeAccessPlan::from(plan),
        AccessSources::Many(first, second, rest) => ir::EdgeAccessPlan::Intersect(
            ir::AtLeast::<_, 2>::from_pair_and_rest(first, second, rest),
        ),
    }
}

/// The edge counterpart of [`node_predicate_intersection_from_sources`].
pub(in crate::rules::access) fn edge_predicate_intersection_from_sources(
    plans: Vec<ir::EdgeAccessSourcePlan>,
) -> ir::EdgeAccessPlan {
    let plan = edge_intersection_from_sources(plans);
    let ir::EdgeAccessPlan::Intersect(children) = &plan else {
        return plan;
    };
    ir::EdgeAccessPlan::Intersect(
        ir::AtLeast::try_from_vec(narrowest_range_first(
            children.iter().cloned().collect(),
            |source| {
                let ir::EdgeAccessPlan::RangeIndex {
                    range, iteration, ..
                } = source.as_ref()
                else {
                    return None;
                };
                Some((range, *iteration))
            },
        ))
        .expect("reordering keeps the intersection's arity"),
    )
}

/// Move the narrowest range of `plans` to the place of the first range,
/// unless a range is reverse; other plans keep their order. `range` reads a
/// plan's range and iteration.
fn narrowest_range_first<S>(
    mut plans: Vec<S>,
    range: impl Fn(&S) -> Option<(&ir::IndexRange, ir::RangeScanIteration)>,
) -> Vec<S> {
    let ranges = plans
        .iter()
        .enumerate()
        .filter_map(|(position, plan)| {
            range(plan).map(|(bounds, iteration)| (position, bounds.width(), iteration))
        })
        .collect::<Vec<_>>();
    if ranges
        .iter()
        .any(|(_, _, iteration)| *iteration == ir::RangeScanIteration::Reverse)
    {
        return plans;
    }
    let (Some(&(first, _, _)), Some(&(narrowest, _, _))) = (
        ranges.first(),
        ranges.iter().min_by_key(|(_, width, _)| *width),
    ) else {
        return plans;
    };
    let narrowest = plans.remove(narrowest);
    plans.insert(first, narrowest);
    plans
}

/// Fold every range of `plans` into the first kept range with the same key
/// whose bounds it provably intersects; other plans keep their order. Only an
/// ordering reverses a scan, so a merged range is reverse when either range
/// was. `None` when two ranges on one key are [proven disjoint]. `range` reads
/// a plan's range, and `with_range` rebuilds a range plan with new bounds and
/// iteration.
///
/// Quadratic in the number of range sources, which is the number of range
/// conjuncts the query wrote.
///
/// [proven disjoint]: ir::IndexRange::proven_disjoint
fn merge_same_key_ranges<S>(
    plans: Vec<S>,
    range: impl Fn(
        &S,
    ) -> Option<(
        &catalog::ScopedPropertyDirectionKey,
        &ir::IndexRange,
        ir::RangeScanIteration,
    )>,
    with_range: impl Fn(&S, ir::IndexRange, ir::RangeScanIteration) -> S,
) -> Option<Vec<S>> {
    plans.into_iter().try_fold(Vec::new(), |mut kept, plan| {
        let Some((key, bounds, iteration)) = range(&plan) else {
            kept.push(plan);
            return Some(kept);
        };
        let same_key = kept
            .iter()
            .enumerate()
            .filter_map(|(position, existing)| {
                let (existing_key, existing_bounds, existing_iteration) = range(existing)?;
                (existing_key == key).then_some((position, existing_bounds, existing_iteration))
            })
            .collect::<Vec<_>>();
        if same_key
            .iter()
            .any(|(_, existing_bounds, _)| existing_bounds.proven_disjoint(bounds))
        {
            return None;
        }
        let merged =
            same_key
                .into_iter()
                .find_map(|(position, existing_bounds, existing_iteration)| {
                    let iteration = match existing_iteration {
                        ir::RangeScanIteration::Forward => iteration,
                        ir::RangeScanIteration::Reverse => ir::RangeScanIteration::Reverse,
                    };
                    existing_bounds
                        .intersect(bounds)
                        .map(|bounds| (position, bounds, iteration))
                });
        match merged {
            Some((position, bounds, iteration)) => {
                kept[position] = with_range(&kept[position], bounds, iteration)
            }
            None => kept.push(plan),
        }
        Some(kept)
    })
}

enum AccessSources<T> {
    Empty,
    One(T),
    Many(T, T, Vec<T>),
}

fn access_sources_from_vec<T>(plans: Vec<T>) -> AccessSources<T> {
    let mut plans = plans.into_iter();
    let Some(first) = plans.next() else {
        return AccessSources::Empty;
    };
    let Some(second) = plans.next() else {
        return AccessSources::One(first);
    };
    AccessSources::Many(first, second, plans.collect())
}
