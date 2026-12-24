//! Executable lowering cost accounting.
//!
//! All costs in this module are computed from `StorageCostProfile` so they stay
//! tunable for experiments. The module exposes only the costs needed by
//! selected executable lowering.

use super::contracts;
use super::*;
use crate::{catalog, cost, exec, ir, properties};

pub(super) fn parallel_merge_cost(
    profile: &cost::StorageCostProfile,
    max_concurrency: properties::PositiveUsize,
) -> cost::CostVector {
    profile.parallel_task_overhead(max_concurrency)
}

pub(in crate::exec) fn subplan_cost(plan: &ExecutableSubplan) -> cost::CostVector {
    plan.steps()
        .iter()
        .map(|step| step.cost)
        .fold(cost::CostVector::ZERO, cost::CostVector::serial)
}

pub(in crate::exec) fn foreach_subplan_cost(
    plan: &ExecutableSubplan,
    profile: &cost::StorageCostProfile,
) -> cost::CostVector {
    profile.foreach_wrapper().serial(subplan_cost(plan))
}

pub(in crate::exec) fn node_access_cost(
    plan: &ir::NodeAccessPlan,
    profile: &cost::StorageCostProfile,
) -> cost::CostVector {
    if let Some(set) = super::node_secondary_set(plan) {
        let (id_cost, rows) = node_secondary_set_cost(&set, profile);
        return id_cost.serial(profile.secondary_row_materialization(rows));
    }
    match plan {
        ir::NodeAccessPlan::Empty
        | ir::NodeAccessPlan::EqualityIndex { .. }
        | ir::NodeAccessPlan::RangeIndex { .. } => {
            unreachable!("secondary node leaves have ID-set costs")
        }
        ir::NodeAccessPlan::PointIds { ids } => point_get_cost(profile, ids.as_ref().len()),
        ir::NodeAccessPlan::Intersect(plans) | ir::NodeAccessPlan::Union(plans) => plans
            .iter()
            .map(|plan| node_access_cost(plan, profile))
            .fold(cost::CostVector::ZERO, cost::CostVector::serial),
        ir::NodeAccessPlan::ScanThenFilter { source, .. } => node_access_cost(source, profile)
            .serial(predicate_cost_for_rows(
                profile,
                contracts::node_access_hard_upper_bound(source).map(|rows| rows as u64),
            )),
        // Priced as the scan it may choose at runtime: the index only ever
        // spares rows.
        ir::NodeAccessPlan::SubstringFilter(filter) => node_access_cost(filter.scope(), profile)
            .serial(predicate_cost_for_rows(
                profile,
                contracts::node_access_hard_upper_bound(filter.scope()).map(|rows| rows as u64),
            )),
        // Each branch reads its index set; residual branches then filter
        // their own rows. Branches run concurrently.
        ir::NodeAccessPlan::BranchResidualUnion(branches) => profile.parallel_reads(
            &branches
                .as_ref()
                .iter()
                .map(|branch| {
                    let read = node_access_cost(branch.source(), profile);
                    match branch.residual() {
                        Some(_) => read.serial(predicate_cost_for_rows(
                            profile,
                            contracts::node_access_hard_upper_bound(branch.source())
                                .map(|rows| rows as u64),
                        )),
                        None => read,
                    }
                })
                .collect::<Vec<_>>(),
        ),
        ir::NodeAccessPlan::AllScan => profile.element_scan(profile.default_unknown_scan_rows),
        ir::NodeAccessPlan::LabelScan { .. } => {
            profile.label_scan(profile.default_unknown_scan_rows)
        }
        ir::NodeAccessPlan::OrderedRange { iteration, .. } => {
            let rows = profile.default_range_index_rows;
            profile
                .ordered_range_scan(rows, *iteration)
                .serial(profile.authoritative_verification(rows))
                .serial(profile.secondary_row_materialization(rows))
        }
        ir::NodeAccessPlan::FromParam { .. }
        | ir::NodeAccessPlan::FromVar { .. }
        | ir::NodeAccessPlan::VectorSearch { .. }
        | ir::NodeAccessPlan::TextSearch { .. }
        | ir::NodeAccessPlan::HybridSearch { .. } => scan_cost_for_rows(
            profile,
            contracts::node_access_hard_upper_bound(plan).map(|rows| rows as u64),
        ),
    }
}

pub(in crate::exec) fn edge_access_cost(
    plan: &ir::EdgeAccessPlan,
    profile: &cost::StorageCostProfile,
) -> cost::CostVector {
    if let Some(set) = super::edge_secondary_set(plan) {
        let (id_cost, rows) = edge_secondary_set_cost(&set, profile);
        return id_cost.serial(profile.secondary_row_materialization(rows));
    }
    match plan {
        ir::EdgeAccessPlan::Empty
        | ir::EdgeAccessPlan::EqualityIndex { .. }
        | ir::EdgeAccessPlan::RangeIndex { .. } => {
            unreachable!("secondary edge leaves have ID-set costs")
        }
        ir::EdgeAccessPlan::PointIds { ids } => point_get_cost(profile, ids.as_ref().len()),
        ir::EdgeAccessPlan::Intersect(plans) | ir::EdgeAccessPlan::Union(plans) => plans
            .iter()
            .map(|plan| edge_access_cost(plan, profile))
            .fold(cost::CostVector::ZERO, cost::CostVector::serial),
        ir::EdgeAccessPlan::ScanThenFilter { source, .. } => edge_access_cost(source, profile)
            .serial(predicate_cost_for_rows(
                profile,
                contracts::edge_access_hard_upper_bound(source).map(|rows| rows as u64),
            )),
        // Priced as the scan it may choose at runtime: the index only ever
        // spares rows.
        ir::EdgeAccessPlan::SubstringFilter(filter) => edge_access_cost(filter.scope(), profile)
            .serial(predicate_cost_for_rows(
                profile,
                contracts::edge_access_hard_upper_bound(filter.scope()).map(|rows| rows as u64),
            )),
        // Each branch reads its index set; residual branches then filter
        // their own rows. Branches run concurrently.
        ir::EdgeAccessPlan::BranchResidualUnion(branches) => profile.parallel_reads(
            &branches
                .as_ref()
                .iter()
                .map(|branch| {
                    let read = edge_access_cost(branch.source(), profile);
                    match branch.residual() {
                        Some(_) => read.serial(predicate_cost_for_rows(
                            profile,
                            contracts::edge_access_hard_upper_bound(branch.source())
                                .map(|rows| rows as u64),
                        )),
                        None => read,
                    }
                })
                .collect::<Vec<_>>(),
        ),
        ir::EdgeAccessPlan::AllScan => profile.element_scan(profile.default_unknown_scan_rows),
        ir::EdgeAccessPlan::LabelScan { .. } => {
            profile.label_scan(profile.default_unknown_scan_rows)
        }
        ir::EdgeAccessPlan::OrderedRange { iteration, .. } => {
            let rows = profile.default_range_index_rows;
            profile
                .ordered_range_scan(rows, *iteration)
                .serial(profile.authoritative_verification(rows))
                .serial(profile.secondary_row_materialization(rows))
        }
        ir::EdgeAccessPlan::FromParam { .. }
        | ir::EdgeAccessPlan::FromVar { .. }
        | ir::EdgeAccessPlan::VectorSearch { .. }
        | ir::EdgeAccessPlan::TextSearch { .. }
        | ir::EdgeAccessPlan::HybridSearch { .. } => scan_cost_for_rows(
            profile,
            contracts::edge_access_hard_upper_bound(plan).map(|rows| rows as u64),
        ),
    }
}

fn point_get_cost(profile: &cost::StorageCostProfile, count: usize) -> cost::CostVector {
    properties::PositiveUsize::new(count)
        .map_or(cost::CostVector::ZERO, |count| profile.point_gets(count))
}

fn bitmap_expr_cost(
    values: usize,
    children: impl IntoIterator<Item = (cost::CostVector, cost::EstimatedRows)>,
    intersect: bool,
    profile: &cost::StorageCostProfile,
) -> (cost::CostVector, cost::EstimatedRows) {
    if values != 0 {
        let per_value = profile.equality_index_rows(None);
        let rows = cost::EstimatedRows::rows(per_value.as_rows().saturating_mul(values as u64));
        let cost = if values == 1 {
            profile.bitmap_equality_lookup(rows)
        } else {
            profile.bitmap_equality_batch(properties::PositiveUsize::at_least_one(values), rows)
        };
        return (cost, rows);
    }
    let children = children.into_iter().collect::<Vec<_>>();
    let input_rows = cost::EstimatedRows::rows(
        children
            .iter()
            .map(|(_, rows)| rows.as_rows())
            .fold(0_u64, u64::saturating_add),
    );
    let rows = if intersect {
        children
            .iter()
            .map(|(_, rows)| *rows)
            .min()
            .expect("bitmap set operation has children")
    } else {
        cost::EstimatedRows::rows(
            children
                .iter()
                .map(|(_, rows)| rows.as_rows())
                .fold(0_u64, u64::saturating_add),
        )
    };
    // The executor reads bitmap children concurrently.
    let costs = children
        .into_iter()
        .map(|(cost, _)| cost)
        .collect::<Vec<_>>();
    let cost = profile
        .parallel_reads(&costs)
        .serial(profile.secondary_set_operation(input_rows));
    (cost, rows)
}

fn node_bitmap_cost(
    bitmap: &exec::ExecNodeBitmapExpr,
    profile: &cost::StorageCostProfile,
) -> (cost::CostVector, cost::EstimatedRows) {
    match bitmap {
        exec::ExecNodeBitmapExpr::PointRead { .. } => {
            bitmap_expr_cost(1, core::iter::empty(), false, profile)
        }
        exec::ExecNodeBitmapExpr::BatchedUnionRead { values, .. } => {
            bitmap_expr_cost(values.len(), core::iter::empty(), false, profile)
        }
        exec::ExecNodeBitmapExpr::Union { driver, rest } => bitmap_expr_cost(
            0,
            core::iter::once(node_bitmap_cost(driver, profile))
                .chain(rest.iter().map(|child| node_bitmap_cost(child, profile))),
            false,
            profile,
        ),
        exec::ExecNodeBitmapExpr::Intersect { driver, rest } => bitmap_expr_cost(
            0,
            core::iter::once(node_bitmap_cost(driver, profile))
                .chain(rest.iter().map(|child| node_bitmap_cost(child, profile))),
            true,
            profile,
        ),
    }
}

fn edge_bitmap_cost(
    bitmap: &exec::ExecEdgeBitmapExpr,
    profile: &cost::StorageCostProfile,
) -> (cost::CostVector, cost::EstimatedRows) {
    match bitmap {
        exec::ExecEdgeBitmapExpr::PointRead { .. } => {
            bitmap_expr_cost(1, core::iter::empty(), false, profile)
        }
        exec::ExecEdgeBitmapExpr::BatchedUnionRead { values, .. } => {
            bitmap_expr_cost(values.len(), core::iter::empty(), false, profile)
        }
        exec::ExecEdgeBitmapExpr::Union { driver, rest } => bitmap_expr_cost(
            0,
            core::iter::once(edge_bitmap_cost(driver, profile))
                .chain(rest.iter().map(|child| edge_bitmap_cost(child, profile))),
            false,
            profile,
        ),
        exec::ExecEdgeBitmapExpr::Intersect { driver, rest } => bitmap_expr_cost(
            0,
            core::iter::once(edge_bitmap_cost(driver, profile))
                .chain(rest.iter().map(|child| edge_bitmap_cost(child, profile))),
            true,
            profile,
        ),
    }
}

fn node_secondary_set_cost(
    set: &exec::ExecNodeSecondarySetPlan,
    profile: &cost::StorageCostProfile,
) -> (cost::CostVector, cost::EstimatedRows) {
    match set {
        exec::ExecNodeSecondarySetPlan::Empty => {
            (cost::CostVector::ZERO, cost::EstimatedRows::ZERO)
        }
        exec::ExecNodeSecondarySetPlan::Bitmap(bitmap) => node_bitmap_cost(bitmap, profile),
        exec::ExecNodeSecondarySetPlan::UniqueUnion { values, .. } => {
            let rows = cost::EstimatedRows::rows(values.len() as u64);
            (
                profile.unique_equality_batch(
                    properties::PositiveUsize::at_least_one(values.len()),
                    rows,
                ),
                rows,
            )
        }
        exec::ExecNodeSecondarySetPlan::Unique { .. } => {
            let rows = profile.unique_equality_rows(None);
            (profile.unique_equality_lookup(rows), rows)
        }
        exec::ExecNodeSecondarySetPlan::AuthoritativeScan(_) => {
            let rows = profile.default_unknown_scan_rows;
            (profile.null_equality_scan(rows), rows)
        }
        exec::ExecNodeSecondarySetPlan::DynamicEquality { index, .. } => {
            let rows = match index.uniqueness {
                catalog::IndexUniqueness::Unique => profile.unique_equality_rows(None),
                catalog::IndexUniqueness::NonUnique => profile.equality_index_rows(None),
            };
            let cost = match index.uniqueness {
                catalog::IndexUniqueness::Unique => profile.unique_equality_lookup(rows),
                catalog::IndexUniqueness::NonUnique => profile.bitmap_equality_lookup(rows),
            };
            (cost, rows)
        }
        exec::ExecNodeSecondarySetPlan::DynamicMembership { index, values, .. } => {
            let rows = match index.uniqueness {
                catalog::IndexUniqueness::Unique => profile.unique_equality_rows(None),
                catalog::IndexUniqueness::NonUnique => profile.equality_index_rows(None),
            };
            let lookup = match index.uniqueness {
                catalog::IndexUniqueness::Unique => profile.unique_equality_lookup(rows),
                catalog::IndexUniqueness::NonUnique => profile.bitmap_equality_lookup(rows),
            };
            let max_values = values.max_values().get() as u64;
            let rows = cost::EstimatedRows::rows(rows.as_rows().saturating_mul(max_values));
            (
                lookup
                    .saturating_mul(max_values)
                    .serial(profile.null_equality_scan(profile.default_unknown_scan_rows)),
                rows,
            )
        }
        exec::ExecNodeSecondarySetPlan::Range(driver) => {
            let rows = profile.default_range_index_rows;
            (
                profile
                    .ordered_range_scan(rows, driver.iteration)
                    .serial(profile.authoritative_verification(rows)),
                rows,
            )
        }
        exec::ExecNodeSecondarySetPlan::Intersect { driver, rest } => {
            // The executor reads null equalities after the other children,
            // one at a time, so they verify only the rows the others keep.
            let (nulls, others): (Vec<_>, Vec<_>) = core::iter::once(driver.as_ref())
                .chain(rest.iter())
                .map(|child| {
                    (
                        matches!(
                            child,
                            exec::ExecNodeSecondarySetPlan::AuthoritativeScan(
                                exec::ExecNodeAuthoritativeScanPredicate::NullEquality { .. }
                            )
                        ),
                        node_secondary_set_cost(child, profile),
                    )
                })
                .partition(|(null, _)| *null);
            let children = || others.iter().chain(&nulls).map(|(_, child)| child);
            let rows = children()
                .map(|(_, rows)| *rows)
                .min()
                .expect("secondary intersection has children");
            let input_rows = cost::EstimatedRows::rows(
                children()
                    .map(|(_, rows)| rows.as_rows())
                    .fold(0_u64, u64::saturating_add),
            );
            let cost = profile
                .parallel_reads(
                    &others
                        .iter()
                        .map(|(_, (cost, _))| *cost)
                        .collect::<Vec<_>>(),
                )
                .serial(
                    nulls
                        .iter()
                        .map(|(_, (cost, _))| *cost)
                        .fold(cost::CostVector::ZERO, cost::CostVector::serial),
                )
                .serial(profile.secondary_set_operation(input_rows));
            (cost, rows)
        }
        exec::ExecNodeSecondarySetPlan::Union { driver, rest } => {
            let children = core::iter::once(driver.as_ref())
                .chain(rest.iter())
                .map(|child| node_secondary_set_cost(child, profile))
                .collect::<Vec<_>>();
            let rows = cost::EstimatedRows::rows(
                children
                    .iter()
                    .map(|(_, rows)| rows.as_rows())
                    .fold(0_u64, u64::saturating_add),
            );
            let costs = children
                .into_iter()
                .map(|(cost, _)| cost)
                .collect::<Vec<_>>();
            let cost = profile
                .parallel_reads(&costs)
                .serial(profile.secondary_set_operation(rows));
            (cost, rows)
        }
        exec::ExecNodeSecondarySetPlan::OrderedIntersect { driver, filters } => {
            // Filters are read concurrently before the ordered driver scans
            // against their combined set.
            let driver_rows = profile.default_range_index_rows;
            let (filter_costs, filter_rows): (Vec<_>, Vec<_>) = filters
                .iter()
                .map(|filter| node_secondary_set_cost(filter, profile))
                .unzip();
            let rows = filter_rows
                .into_iter()
                .fold(driver_rows, cost::EstimatedRows::min);
            (
                profile
                    .parallel_reads(&filter_costs)
                    .serial(profile.ordered_range_scan(driver_rows, driver.iteration))
                    .serial(profile.authoritative_verification(rows))
                    .serial(profile.secondary_set_operation(driver_rows)),
                rows,
            )
        }
    }
}

fn edge_secondary_set_cost(
    set: &exec::ExecEdgeSecondarySetPlan,
    profile: &cost::StorageCostProfile,
) -> (cost::CostVector, cost::EstimatedRows) {
    match set {
        exec::ExecEdgeSecondarySetPlan::Empty => {
            (cost::CostVector::ZERO, cost::EstimatedRows::ZERO)
        }
        exec::ExecEdgeSecondarySetPlan::Bitmap(bitmap) => edge_bitmap_cost(bitmap, profile),
        exec::ExecEdgeSecondarySetPlan::UniqueUnion { values, .. } => {
            let rows = cost::EstimatedRows::rows(values.len() as u64);
            (
                profile.unique_equality_batch(
                    properties::PositiveUsize::at_least_one(values.len()),
                    rows,
                ),
                rows,
            )
        }
        exec::ExecEdgeSecondarySetPlan::Unique { .. } => {
            let rows = profile.unique_equality_rows(None);
            (profile.unique_equality_lookup(rows), rows)
        }
        exec::ExecEdgeSecondarySetPlan::AuthoritativeScan(_) => {
            let rows = profile.default_unknown_scan_rows;
            (profile.null_equality_scan(rows), rows)
        }
        exec::ExecEdgeSecondarySetPlan::DynamicEquality { index, .. } => {
            let rows = match index.uniqueness {
                catalog::IndexUniqueness::Unique => profile.unique_equality_rows(None),
                catalog::IndexUniqueness::NonUnique => profile.equality_index_rows(None),
            };
            let cost = match index.uniqueness {
                catalog::IndexUniqueness::Unique => profile.unique_equality_lookup(rows),
                catalog::IndexUniqueness::NonUnique => profile.bitmap_equality_lookup(rows),
            };
            (cost, rows)
        }
        exec::ExecEdgeSecondarySetPlan::DynamicMembership { index, values, .. } => {
            let one = match index.uniqueness {
                catalog::IndexUniqueness::Unique => profile.unique_equality_rows(None),
                catalog::IndexUniqueness::NonUnique => profile.equality_index_rows(None),
            };
            let lookup = match index.uniqueness {
                catalog::IndexUniqueness::Unique => profile.unique_equality_lookup(one),
                catalog::IndexUniqueness::NonUnique => profile.bitmap_equality_lookup(one),
            };
            let max_values = values.max_values().get() as u64;
            let rows = cost::EstimatedRows::rows(one.as_rows().saturating_mul(max_values));
            (
                lookup
                    .saturating_mul(max_values)
                    .serial(profile.null_equality_scan(profile.default_unknown_scan_rows)),
                rows,
            )
        }
        exec::ExecEdgeSecondarySetPlan::Range(driver) => {
            let rows = profile.default_range_index_rows;
            (
                profile
                    .ordered_range_scan(rows, driver.iteration)
                    .serial(profile.authoritative_verification(rows)),
                rows,
            )
        }
        exec::ExecEdgeSecondarySetPlan::Intersect { driver, rest } => {
            // The executor reads null equalities after the other children,
            // one at a time, so they verify only the rows the others keep.
            let (nulls, others): (Vec<_>, Vec<_>) = core::iter::once(driver.as_ref())
                .chain(rest.iter())
                .map(|child| {
                    (
                        matches!(
                            child,
                            exec::ExecEdgeSecondarySetPlan::AuthoritativeScan(
                                exec::ExecEdgeAuthoritativeScanPredicate::NullEquality { .. }
                            )
                        ),
                        edge_secondary_set_cost(child, profile),
                    )
                })
                .partition(|(null, _)| *null);
            let children = || others.iter().chain(&nulls).map(|(_, child)| child);
            let rows = children()
                .map(|(_, rows)| *rows)
                .min()
                .expect("secondary intersection has children");
            let input_rows = cost::EstimatedRows::rows(
                children()
                    .map(|(_, rows)| rows.as_rows())
                    .fold(0_u64, u64::saturating_add),
            );
            let cost = profile
                .parallel_reads(
                    &others
                        .iter()
                        .map(|(_, (cost, _))| *cost)
                        .collect::<Vec<_>>(),
                )
                .serial(
                    nulls
                        .iter()
                        .map(|(_, (cost, _))| *cost)
                        .fold(cost::CostVector::ZERO, cost::CostVector::serial),
                )
                .serial(profile.secondary_set_operation(input_rows));
            (cost, rows)
        }
        exec::ExecEdgeSecondarySetPlan::Union { driver, rest } => {
            let children = core::iter::once(driver.as_ref())
                .chain(rest.iter())
                .map(|child| edge_secondary_set_cost(child, profile))
                .collect::<Vec<_>>();
            let rows = cost::EstimatedRows::rows(
                children
                    .iter()
                    .map(|(_, rows)| rows.as_rows())
                    .fold(0_u64, u64::saturating_add),
            );
            let costs = children
                .into_iter()
                .map(|(cost, _)| cost)
                .collect::<Vec<_>>();
            let cost = profile
                .parallel_reads(&costs)
                .serial(profile.secondary_set_operation(rows));
            (cost, rows)
        }
        exec::ExecEdgeSecondarySetPlan::OrderedIntersect { driver, filters } => {
            // Filters are read concurrently before the ordered driver scans
            // against their combined set.
            let driver_rows = profile.default_range_index_rows;
            let (filter_costs, filter_rows): (Vec<_>, Vec<_>) = filters
                .iter()
                .map(|filter| edge_secondary_set_cost(filter, profile))
                .unzip();
            let rows = filter_rows
                .into_iter()
                .fold(driver_rows, cost::EstimatedRows::min);
            (
                profile
                    .parallel_reads(&filter_costs)
                    .serial(profile.ordered_range_scan(driver_rows, driver.iteration))
                    .serial(profile.authoritative_verification(rows))
                    .serial(profile.secondary_set_operation(driver_rows)),
                rows,
            )
        }
    }
}

fn scan_cost_for_rows(profile: &cost::StorageCostProfile, rows: Option<u64>) -> cost::CostVector {
    profile.range_scan(rows.map_or(profile.default_unknown_scan_rows, cost::EstimatedRows::rows))
}

pub(in crate::exec) fn predicate_cost_for_rows(
    profile: &cost::StorageCostProfile,
    rows: Option<u64>,
) -> cost::CostVector {
    let rows = rows.unwrap_or_else(|| profile.default_unknown_scan_rows.as_rows());
    profile.stored_predicate_filter(cost::EstimatedRows::rows(rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selective_equality_lowering_costs_scan_and_bitmap_work_consistently() {
        let profile = cost::StorageCostProfile::default();
        let label = ir::NonEmptyString::new("Resource").unwrap();
        let key = catalog::ScopedPropertyKey::try_new("Resource", "deleted").unwrap();
        let value = ir::IndexValue::Literal(
            ir::SecondaryIndexLiteral::new(helix_ast::value::PropertyValue::Bool(true)).unwrap(),
        );
        let exec::ExecNodeAccessPlan::Bitmap { bitmap: node } =
            exec::ExecNodeAccessPlan::exact_equality(
                catalog::NodeEqualityIndexMeta::try_new("node-deleted").unwrap(),
                key.clone(),
                value.clone(),
            )
        else {
            panic!("non-unique equality uses a bitmap")
        };
        let exec::ExecEdgeAccessPlan::Bitmap { bitmap: edge } =
            exec::ExecEdgeAccessPlan::exact_equality(
                catalog::EdgeEqualityIndexMeta::try_new("edge-deleted").unwrap(),
                key,
                value,
            )
        else {
            panic!("non-unique equality uses a bitmap")
        };
        let lookup = profile.bitmap_equality_lookup(profile.default_equality_index_rows);
        // Both bitmaps are read concurrently, then combined once.
        let expected_ids = profile
            .parallel_reads(&[lookup, lookup])
            .serial(profile.secondary_set_operation(cost::EstimatedRows::rows(20)));
        assert_eq!(expected_ids.latency.as_micros(), 5_130);
        assert_eq!(expected_ids.parallel_width, 2);
        for (node, edge, expected_rows) in [
            (
                exec::ExecNodeBitmapExpr::Intersect {
                    driver: Box::new(node.clone()),
                    rest: ir::AtLeast::from_one(node.clone()),
                },
                exec::ExecEdgeBitmapExpr::Intersect {
                    driver: Box::new(edge.clone()),
                    rest: ir::AtLeast::from_one(edge.clone()),
                },
                10,
            ),
            (
                exec::ExecNodeBitmapExpr::Union {
                    driver: Box::new(node.clone()),
                    rest: ir::AtLeast::from_one(node.clone()),
                },
                exec::ExecEdgeBitmapExpr::Union {
                    driver: Box::new(edge.clone()),
                    rest: ir::AtLeast::from_one(edge.clone()),
                },
                20,
            ),
        ] {
            assert_eq!(
                node_bitmap_cost(&node, &profile),
                (expected_ids, cost::EstimatedRows::rows(expected_rows))
            );
            assert_eq!(
                edge_bitmap_cost(&edge, &profile),
                (expected_ids, cost::EstimatedRows::rows(expected_rows))
            );
        }
        let node = exec::ExecNodeSecondarySetPlan::Intersect {
            driver: Box::new(exec::ExecNodeSecondarySetPlan::Bitmap(node)),
            rest: ir::AtLeast::from_one(exec::ExecNodeSecondarySetPlan::Empty),
        };
        let edge = exec::ExecEdgeSecondarySetPlan::Intersect {
            driver: Box::new(exec::ExecEdgeSecondarySetPlan::Bitmap(edge)),
            rest: ir::AtLeast::from_one(exec::ExecEdgeSecondarySetPlan::Empty),
        };
        // The empty child reads nothing, so only the bitmap read is charged.
        let expected_ids =
            lookup.serial(profile.secondary_set_operation(profile.default_equality_index_rows));
        assert_eq!(
            node_secondary_set_cost(&node, &profile),
            (expected_ids, cost::EstimatedRows::ZERO)
        );
        assert_eq!(
            edge_secondary_set_cost(&edge, &profile),
            (expected_ids, cost::EstimatedRows::ZERO)
        );
        assert_eq!(
            node_access_cost(
                &ir::NodeAccessPlan::LabelScan {
                    label: label.clone()
                },
                &profile
            ),
            profile.label_scan(profile.default_unknown_scan_rows)
        );
        assert_eq!(
            edge_access_cost(&ir::EdgeAccessPlan::LabelScan { label }, &profile),
            profile.label_scan(profile.default_unknown_scan_rows)
        );
        assert_eq!(
            node_access_cost(&ir::NodeAccessPlan::AllScan, &profile),
            profile.element_scan(profile.default_unknown_scan_rows)
        );
        assert_eq!(
            edge_access_cost(&ir::EdgeAccessPlan::AllScan, &profile),
            profile.element_scan(profile.default_unknown_scan_rows)
        );
    }

    #[test]
    fn unique_edge_secondary_sets_cost_as_unique_node_sets_do() {
        let profile = cost::StorageCostProfile::default();
        let node_key = catalog::ScopedPropertyKey::try_new("User", "email").unwrap();
        let edge_key = catalog::ScopedPropertyKey::try_new("PAID", "event_id").unwrap();
        let node_index = catalog::NodeEqualityIndexMeta::try_new("user-email")
            .unwrap()
            .with_uniqueness(catalog::IndexUniqueness::Unique);
        let edge_index = catalog::EdgeEqualityIndexMeta::try_new("paid-event")
            .unwrap()
            .with_uniqueness(catalog::IndexUniqueness::Unique);
        let literal = |value: &str| {
            ir::IndexValue::Literal(
                ir::SecondaryIndexLiteral::new(helix_ast::value::PropertyValue::from(value))
                    .unwrap(),
            )
        };
        let param = || ir::NonEmptyString::new("value").unwrap();
        let domain =
            || ir::RuntimeEqualitySet::new(param(), std::num::NonZeroUsize::new(4).unwrap());
        let cases = [
            ir::AtLeast::from_one(literal("a")),
            ir::AtLeast::from_one_and_rest(literal("a"), vec![literal("b")]),
            ir::AtLeast::from_one(ir::IndexValue::Param(param())),
            ir::AtLeast::from_one(ir::IndexValue::ParamSet(domain())),
        ];
        for values in cases {
            let node = exec::ExecNodeSecondarySetPlan::exact_equalities(
                node_index.clone(),
                node_key.clone(),
                values.clone(),
            );
            let edge = exec::ExecEdgeSecondarySetPlan::exact_equalities(
                edge_index.clone(),
                edge_key.clone(),
                values,
            );
            assert!(!matches!(edge, exec::ExecEdgeSecondarySetPlan::Bitmap(_)));
            assert_eq!(
                edge_secondary_set_cost(&edge, &profile),
                node_secondary_set_cost(&node, &profile),
                "{edge:?}"
            );
        }
        let one = edge_secondary_set_cost(
            &exec::ExecEdgeSecondarySetPlan::exact_equalities(
                edge_index.clone(),
                edge_key.clone(),
                ir::AtLeast::from_one(literal("a")),
            ),
            &profile,
        );
        let rows = profile.unique_equality_rows(None);
        assert_eq!(one, (profile.unique_equality_lookup(rows), rows));
        // A unique lookup is cheaper than the bitmap read of a non-unique one.
        let bitmap = edge_secondary_set_cost(
            &exec::ExecEdgeSecondarySetPlan::exact_equalities(
                catalog::EdgeEqualityIndexMeta::try_new("paid-currency").unwrap(),
                edge_key,
                ir::AtLeast::from_one(literal("a")),
            ),
            &profile,
        );
        assert!(one.1 < bitmap.1, "{one:?} {bitmap:?}");
    }
}
