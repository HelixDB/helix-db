//! Pure secondary-index access lowering.
//!
//! Eligible logical access trees become one executable ID-set operation. Mixed
//! trees return `None` and retain the legacy row-stream lowering path.

use crate::{exec, ir};

pub(crate) fn node_secondary_set(
    plan: &ir::NodeAccessPlan,
) -> Option<exec::ExecNodeSecondarySetPlan> {
    match plan {
        ir::NodeAccessPlan::Empty => Some(exec::ExecNodeSecondarySetPlan::Empty),
        ir::NodeAccessPlan::EqualityIndex { index, key, value } => {
            Some(exec::exact_node_equality(index.clone(), key.clone(), value.clone()).into())
        }
        ir::NodeAccessPlan::RangeIndex {
            index,
            key,
            range,
            iteration,
        } => Some(exec::ExecNodeSecondarySetPlan::Range(
            exec::ExecNodeSecondaryRangePlan {
                iteration: *iteration,
                index: index.clone(),
                key: key.clone(),
                range: range.clone(),
            },
        )),
        ir::NodeAccessPlan::Union(children) => {
            let children = children
                .iter()
                .map(|child| node_secondary_set(child.as_ref()))
                .collect::<Option<Vec<_>>>()?;
            node_union(children)
        }
        ir::NodeAccessPlan::Intersect(children) => {
            let children = children
                .iter()
                .map(|child| node_secondary_set(child.as_ref()))
                .collect::<Option<Vec<_>>>()?;
            node_intersection(children)
        }
        ir::NodeAccessPlan::PointIds { .. }
        | ir::NodeAccessPlan::FromParam { .. }
        | ir::NodeAccessPlan::FromVar { .. }
        | ir::NodeAccessPlan::AllScan
        | ir::NodeAccessPlan::LabelScan { .. }
        | ir::NodeAccessPlan::VectorSearch { .. }
        | ir::NodeAccessPlan::TextSearch { .. }
        | ir::NodeAccessPlan::ScanThenFilter { .. }
        | ir::NodeAccessPlan::SubstringFilter(_)
        | ir::NodeAccessPlan::BranchResidualUnion(_) => None,
    }
}

pub(crate) fn edge_secondary_set(
    plan: &ir::EdgeAccessPlan,
) -> Option<exec::ExecEdgeSecondarySetPlan> {
    match plan {
        ir::EdgeAccessPlan::Empty => Some(exec::ExecEdgeSecondarySetPlan::Empty),
        ir::EdgeAccessPlan::EqualityIndex { index, key, value } => {
            Some(exec::exact_edge_equality(index.clone(), key.clone(), value.clone()).into())
        }
        ir::EdgeAccessPlan::RangeIndex {
            index,
            key,
            range,
            iteration,
        } => Some(exec::ExecEdgeSecondarySetPlan::Range(
            exec::ExecEdgeSecondaryRangePlan {
                iteration: *iteration,
                index: index.clone(),
                key: key.clone(),
                range: range.clone(),
            },
        )),
        ir::EdgeAccessPlan::Union(children) => {
            let children = children
                .iter()
                .map(|child| edge_secondary_set(child.as_ref()))
                .collect::<Option<Vec<_>>>()?;
            edge_union(children)
        }
        ir::EdgeAccessPlan::Intersect(children) => {
            let children = children
                .iter()
                .map(|child| edge_secondary_set(child.as_ref()))
                .collect::<Option<Vec<_>>>()?;
            edge_intersection(children)
        }
        ir::EdgeAccessPlan::PointIds { .. }
        | ir::EdgeAccessPlan::FromParam { .. }
        | ir::EdgeAccessPlan::FromVar { .. }
        | ir::EdgeAccessPlan::AllScan
        | ir::EdgeAccessPlan::LabelScan { .. }
        | ir::EdgeAccessPlan::VectorSearch { .. }
        | ir::EdgeAccessPlan::TextSearch { .. }
        | ir::EdgeAccessPlan::ScanThenFilter { .. }
        | ir::EdgeAccessPlan::SubstringFilter(_)
        | ir::EdgeAccessPlan::BranchResidualUnion(_) => None,
    }
}

fn node_union(
    children: Vec<exec::ExecNodeSecondarySetPlan>,
) -> Option<exec::ExecNodeSecondarySetPlan> {
    let mut flattened = children
        .into_iter()
        .flat_map(|child| match child {
            exec::ExecNodeSecondarySetPlan::Union { driver, rest } => {
                core::iter::once(*driver).chain(rest).collect()
            }
            child => vec![child],
        })
        .filter(|child| !matches!(child, exec::ExecNodeSecondarySetPlan::Empty))
        .collect::<Vec<_>>();
    match flattened.len() {
        0 => Some(exec::ExecNodeSecondarySetPlan::Empty),
        1 => flattened.pop(),
        _ => {
            let unique = flattened
                .iter()
                .map(|child| match child {
                    exec::ExecNodeSecondarySetPlan::Unique {
                        lookup,
                        verification,
                    } if lookup.key == verification.key && lookup.value == verification.value => {
                        Some(lookup)
                    }
                    _ => None,
                })
                .collect::<Option<Vec<_>>>();
            match unique {
                Some(unique)
                    if unique.iter().all(|lookup| {
                        lookup.index == unique[0].index && lookup.key == unique[0].key
                    }) =>
                {
                    let first = unique[0];
                    return Some(exec::ExecNodeSecondarySetPlan::UniqueUnion {
                        index: first.index.clone(),
                        key: first.key.clone(),
                        values: ir::AtLeast::try_from_vec(
                            unique.iter().map(|lookup| lookup.value.clone()).collect(),
                        )
                        .expect("unique union has at least two indexed values"),
                    });
                }
                Some(_) | None => {}
            }
            let batch = flattened
                .iter()
                .map(|child| match child {
                    exec::ExecNodeSecondarySetPlan::Bitmap(
                        exec::ExecNodeBitmapExpr::PointRead { index, key, value },
                    ) => Some((index.clone(), key.clone(), value.clone())),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>();
            match batch {
                Some(batch)
                    if batch
                        .iter()
                        .all(|(index, key, _)| index == &batch[0].0 && key == &batch[0].1) =>
                {
                    let (index, key, _) = batch[0].clone();
                    let values = batch.into_iter().map(|(_, _, value)| value).collect();
                    return Some(exec::ExecNodeSecondarySetPlan::Bitmap(
                        exec::ExecNodeBitmapExpr::BatchedUnionRead {
                            index,
                            key,
                            values: ir::AtLeast::try_from_vec(values)
                                .expect("batched equality union has at least two values"),
                        },
                    ));
                }
                Some(_) | None => {}
            }
            let driver = flattened.remove(0);
            Some(exec::ExecNodeSecondarySetPlan::Union {
                driver: Box::new(driver),
                rest: ir::AtLeast::try_from_vec(flattened)
                    .expect("multi-child node union leaves at least one child"),
            })
        }
    }
}

fn edge_union(
    children: Vec<exec::ExecEdgeSecondarySetPlan>,
) -> Option<exec::ExecEdgeSecondarySetPlan> {
    let mut flattened = children
        .into_iter()
        .flat_map(|child| match child {
            exec::ExecEdgeSecondarySetPlan::Union { driver, rest } => {
                core::iter::once(*driver).chain(rest).collect()
            }
            child => vec![child],
        })
        .filter(|child| !matches!(child, exec::ExecEdgeSecondarySetPlan::Empty))
        .collect::<Vec<_>>();
    match flattened.len() {
        0 => Some(exec::ExecEdgeSecondarySetPlan::Empty),
        1 => flattened.pop(),
        _ => {
            let unique = flattened
                .iter()
                .map(|child| match child {
                    exec::ExecEdgeSecondarySetPlan::Unique {
                        lookup,
                        verification,
                    } if lookup.key == verification.key && lookup.value == verification.value => {
                        Some(lookup)
                    }
                    _ => None,
                })
                .collect::<Option<Vec<_>>>();
            match unique {
                Some(unique)
                    if unique.iter().all(|lookup| {
                        lookup.index == unique[0].index && lookup.key == unique[0].key
                    }) =>
                {
                    let first = unique[0];
                    return Some(exec::ExecEdgeSecondarySetPlan::UniqueUnion {
                        index: first.index.clone(),
                        key: first.key.clone(),
                        values: ir::AtLeast::try_from_vec(
                            unique.iter().map(|lookup| lookup.value.clone()).collect(),
                        )
                        .expect("unique union has at least two indexed values"),
                    });
                }
                Some(_) | None => {}
            }
            let batch = flattened
                .iter()
                .map(|child| match child {
                    exec::ExecEdgeSecondarySetPlan::Bitmap(
                        exec::ExecEdgeBitmapExpr::PointRead { index, key, value },
                    ) => Some((index.clone(), key.clone(), value.clone())),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>();
            match batch {
                Some(batch)
                    if batch
                        .iter()
                        .all(|(index, key, _)| index == &batch[0].0 && key == &batch[0].1) =>
                {
                    let (index, key, _) = batch[0].clone();
                    let values = batch.into_iter().map(|(_, _, value)| value).collect();
                    return Some(exec::ExecEdgeSecondarySetPlan::Bitmap(
                        exec::ExecEdgeBitmapExpr::BatchedUnionRead {
                            index,
                            key,
                            values: ir::AtLeast::try_from_vec(values)
                                .expect("batched equality union has at least two values"),
                        },
                    ));
                }
                Some(_) | None => {}
            }
            let driver = flattened.remove(0);
            Some(exec::ExecEdgeSecondarySetPlan::Union {
                driver: Box::new(driver),
                rest: ir::AtLeast::try_from_vec(flattened)
                    .expect("multi-child edge union leaves at least one child"),
            })
        }
    }
}

fn node_intersection(
    mut children: Vec<exec::ExecNodeSecondarySetPlan>,
) -> Option<exec::ExecNodeSecondarySetPlan> {
    fn flatten(
        child: exec::ExecNodeSecondarySetPlan,
        out: &mut Vec<exec::ExecNodeSecondarySetPlan>,
    ) {
        match child {
            exec::ExecNodeSecondarySetPlan::Intersect { driver, rest } => {
                flatten(*driver, out);
                for child in rest {
                    flatten(child, out);
                }
            }
            exec::ExecNodeSecondarySetPlan::OrderedIntersect { driver, filters } => {
                out.push(exec::ExecNodeSecondarySetPlan::Range(driver));
                for child in filters {
                    flatten(child, out);
                }
            }
            child => out.push(child),
        }
    }
    let mut flattened = Vec::new();
    for child in children {
        flatten(child, &mut flattened);
    }
    children = flattened;

    if children
        .iter()
        .any(|child| matches!(child, exec::ExecNodeSecondarySetPlan::Empty))
    {
        return Some(exec::ExecNodeSecondarySetPlan::Empty);
    }
    let driver = children
        .iter()
        .enumerate()
        .find_map(|(position, child)| match child {
            exec::ExecNodeSecondarySetPlan::Range(driver) => Some((position, driver.clone())),
            _ => None,
        });
    match driver {
        Some((position, driver)) => {
            children.remove(position);
            Some(exec::ExecNodeSecondarySetPlan::OrderedIntersect {
                driver,
                filters: ir::AtLeast::try_from_vec(children)
                    .expect("logical intersection leaves at least one filter"),
            })
        }
        None => {
            let driver = children.remove(0);
            Some(exec::ExecNodeSecondarySetPlan::Intersect {
                driver: Box::new(driver),
                rest: ir::AtLeast::try_from_vec(children)
                    .expect("logical node intersection leaves at least one child"),
            })
        }
    }
}

fn edge_intersection(
    mut children: Vec<exec::ExecEdgeSecondarySetPlan>,
) -> Option<exec::ExecEdgeSecondarySetPlan> {
    fn flatten(
        child: exec::ExecEdgeSecondarySetPlan,
        out: &mut Vec<exec::ExecEdgeSecondarySetPlan>,
    ) {
        match child {
            exec::ExecEdgeSecondarySetPlan::Intersect { driver, rest } => {
                flatten(*driver, out);
                for child in rest {
                    flatten(child, out);
                }
            }
            exec::ExecEdgeSecondarySetPlan::OrderedIntersect { driver, filters } => {
                out.push(exec::ExecEdgeSecondarySetPlan::Range(driver));
                for child in filters {
                    flatten(child, out);
                }
            }
            child => out.push(child),
        }
    }
    let mut flattened = Vec::new();
    for child in children {
        flatten(child, &mut flattened);
    }
    children = flattened;

    if children
        .iter()
        .any(|child| matches!(child, exec::ExecEdgeSecondarySetPlan::Empty))
    {
        return Some(exec::ExecEdgeSecondarySetPlan::Empty);
    }
    let driver = children
        .iter()
        .enumerate()
        .find_map(|(position, child)| match child {
            exec::ExecEdgeSecondarySetPlan::Range(driver) => Some((position, driver.clone())),
            _ => None,
        });
    match driver {
        Some((position, driver)) => {
            children.remove(position);
            Some(exec::ExecEdgeSecondarySetPlan::OrderedIntersect {
                driver,
                filters: ir::AtLeast::try_from_vec(children)
                    .expect("logical intersection leaves at least one filter"),
            })
        }
        None => {
            let driver = children.remove(0);
            Some(exec::ExecEdgeSecondarySetPlan::Intersect {
                driver: Box::new(driver),
                rest: ir::AtLeast::try_from_vec(children)
                    .expect("logical edge intersection leaves at least one child"),
            })
        }
    }
}

#[cfg(test)]
mod tests;
