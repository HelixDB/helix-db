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
/// A nested intersection contributes its children, and range sources on the
/// same index key and iteration merge into one range through
/// [`ir::IndexRange::intersect`], at the place of the first. So
/// `p >= a AND p < b` reads the one `[a, b)` range instead of intersecting
/// two half-open scans, whichever rewrite built the intersection. Bounds that
/// cannot be combined at planning time (two dynamic lower bounds, or literals
/// of incomparable types) stay separate sources, exactly as written.
pub(in crate::rules::access) fn node_intersection_from_sources(
    plans: Vec<ir::NodeAccessSourcePlan>,
) -> ir::NodeAccessPlan {
    let plans = merge_same_key_ranges(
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
        |plan, range| match plan.as_ref() {
            ir::NodeAccessPlan::RangeIndex {
                index,
                key,
                iteration,
                ..
            } => ir::NodeAccessSourcePlan::from_unfiltered(ir::NodeAccessPlan::RangeIndex {
                iteration: *iteration,
                index: index.clone(),
                key: key.clone(),
                range,
            }),
            _ => unreachable!("only range sources merge"),
        },
    );
    match access_sources_from_vec(plans) {
        AccessSources::Empty => ir::NodeAccessPlan::Empty,
        AccessSources::One(plan) => ir::NodeAccessPlan::from(plan),
        AccessSources::Many(first, second, rest) => ir::NodeAccessPlan::Intersect(
            ir::AtLeast::<_, 2>::from_pair_and_rest(first, second, rest),
        ),
    }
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
    let plans = merge_same_key_ranges(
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
        |plan, range| match plan.as_ref() {
            ir::EdgeAccessPlan::RangeIndex {
                index,
                key,
                iteration,
                ..
            } => ir::EdgeAccessSourcePlan::from_unfiltered(ir::EdgeAccessPlan::RangeIndex {
                iteration: *iteration,
                index: index.clone(),
                key: key.clone(),
                range,
            }),
            _ => unreachable!("only range sources merge"),
        },
    );
    match access_sources_from_vec(plans) {
        AccessSources::Empty => ir::EdgeAccessPlan::Empty,
        AccessSources::One(plan) => ir::EdgeAccessPlan::from(plan),
        AccessSources::Many(first, second, rest) => ir::EdgeAccessPlan::Intersect(
            ir::AtLeast::<_, 2>::from_pair_and_rest(first, second, rest),
        ),
    }
}

/// Fold every range of `plans` into the first kept range with the same key
/// and iteration whose bounds it provably intersects; other plans keep their
/// order. `range` reads a plan's range, and `with_range` rebuilds a range plan
/// with new bounds.
///
/// Quadratic in the number of range sources, which is the number of range
/// conjuncts the query wrote.
fn merge_same_key_ranges<S>(
    plans: Vec<S>,
    range: impl Fn(
        &S,
    ) -> Option<(
        &catalog::ScopedPropertyDirectionKey,
        &ir::IndexRange,
        ir::RangeScanIteration,
    )>,
    with_range: impl Fn(&S, ir::IndexRange) -> S,
) -> Vec<S> {
    plans.into_iter().fold(Vec::new(), |mut kept, plan| {
        let merged = range(&plan).and_then(|(key, bounds, iteration)| {
            kept.iter().enumerate().find_map(|(position, existing)| {
                let (existing_key, existing_bounds, existing_iteration) = range(existing)?;
                if existing_key != key || existing_iteration != iteration {
                    return None;
                }
                existing_bounds
                    .intersect(bounds)
                    .map(|bounds| (position, bounds))
            })
        });
        match merged {
            Some((position, bounds)) => kept[position] = with_range(&kept[position], bounds),
            None => kept.push(plan),
        }
        kept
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
