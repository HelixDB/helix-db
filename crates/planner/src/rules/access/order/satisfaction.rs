//! Ordered range alternatives retain the logical ORDER BY contract.
use crate::{catalog, ir, logical};

#[derive(Debug, Clone, PartialEq)]
pub(in crate::rules) enum AccessOrderSatisfaction {
    NotSatisfied,
    Satisfied(logical::AccessPath),
}

pub(in crate::rules) fn access_order_satisfaction(
    order: &logical::AccessOrder,
    indexes: &catalog::IndexCatalogSnapshot,
) -> AccessOrderSatisfaction {
    if order
        .access()
        .hard_cardinality_upper_bound()
        .is_some_and(|upper| upper <= 1)
    {
        return AccessOrderSatisfaction::Satisfied(order.access().clone());
    }
    let Some(required) = order.ordering().lead_with_ascending_id_ties() else {
        return AccessOrderSatisfaction::NotSatisfied;
    };
    let access = match order.access() {
        logical::AccessPath::Node(path) => {
            ordered_node_source(path.source().as_ref(), required, indexes).map(|source| {
                logical::AccessPath::Node(logical::NodeAccessPath::new(
                    ir::NodeAccessSourcePlan::from_unfiltered(source),
                ))
            })
        }
        logical::AccessPath::Edge(path) => {
            ordered_edge_source(path.source().as_ref(), required, indexes).map(|source| {
                logical::AccessPath::Edge(logical::EdgeAccessPath::new(
                    ir::EdgeAccessSourcePlan::from_unfiltered(source),
                ))
            })
        }
    };
    match access {
        Some(access) => AccessOrderSatisfaction::Satisfied(access),
        None => AccessOrderSatisfaction::NotSatisfied,
    }
}

fn iteration_for(
    key: &catalog::ScopedPropertyDirectionKey,
    required: &ir::OrderKey,
) -> ir::RangeScanIteration {
    let physical_order = match key.direction {
        helix_ast::index::RangeIndexDirection::Asc => helix_ast::traversal::Order::Asc,
        helix_ast::index::RangeIndexDirection::Desc => helix_ast::traversal::Order::Desc,
    };
    if physical_order == required.order {
        ir::RangeScanIteration::Forward
    } else {
        ir::RangeScanIteration::Reverse
    }
}

fn preferred_directions(
    order: helix_ast::traversal::Order,
) -> [helix_ast::index::RangeIndexDirection; 2] {
    match order {
        helix_ast::traversal::Order::Asc => [
            helix_ast::index::RangeIndexDirection::Asc,
            helix_ast::index::RangeIndexDirection::Desc,
        ],
        helix_ast::traversal::Order::Desc => [
            helix_ast::index::RangeIndexDirection::Desc,
            helix_ast::index::RangeIndexDirection::Asc,
        ],
    }
}

fn select_node_range_index(
    indexes: &catalog::IndexCatalogSnapshot,
    label: &ir::NonEmptyString,
    required: &ir::OrderKey,
) -> Option<(
    catalog::NodeRangeIndexMeta,
    catalog::ScopedPropertyDirectionKey,
    ir::RangeScanIteration,
)> {
    for direction in preferred_directions(required.order) {
        let lookup = (label.as_ref(), required.property.as_ref(), direction);
        if let Some(index) = indexes
            .node_range
            .get(&lookup as &dyn catalog::ScopedPropertyDirectionKeyView)
        {
            let key = catalog::ScopedPropertyDirectionKey::new(
                label.clone(),
                required.property.clone(),
                direction,
            );
            let iteration = iteration_for(&key, required);
            return Some((index.clone(), key, iteration));
        }
    }
    None
}

fn select_edge_range_index(
    indexes: &catalog::IndexCatalogSnapshot,
    label: &ir::NonEmptyString,
    required: &ir::OrderKey,
) -> Option<(
    catalog::EdgeRangeIndexMeta,
    catalog::ScopedPropertyDirectionKey,
    ir::RangeScanIteration,
)> {
    for direction in preferred_directions(required.order) {
        let lookup = (label.as_ref(), required.property.as_ref(), direction);
        if let Some(index) = indexes
            .edge_range
            .get(&lookup as &dyn catalog::ScopedPropertyDirectionKeyView)
        {
            let key = catalog::ScopedPropertyDirectionKey::new(
                label.clone(),
                required.property.clone(),
                direction,
            );
            let iteration = iteration_for(&key, required);
            return Some((index.clone(), key, iteration));
        }
    }
    None
}

fn ordered_node_source(
    source: &ir::NodeAccessPlan,
    required: &ir::OrderKey,
    indexes: &catalog::IndexCatalogSnapshot,
) -> Option<ir::NodeAccessPlan> {
    match source {
        ir::NodeAccessPlan::RangeIndex {
            index, key, range, ..
        } if key.property == required.property => Some(ir::NodeAccessPlan::RangeIndex {
            index: index.clone(),
            key: key.clone(),
            range: range.clone(),
            iteration: iteration_for(key, required),
        }),
        ir::NodeAccessPlan::RangeIndex { .. } => None,
        ir::NodeAccessPlan::OrderedRange {
            index, key, scope, ..
        } if key.property == required.property => {
            if let Some((best_index, best_key, best_iteration)) =
                select_node_range_index(indexes, &key.label, required)
            {
                Some(ir::NodeAccessPlan::OrderedRange {
                    index: best_index,
                    key: best_key,
                    iteration: best_iteration,
                    scope: scope.clone(),
                })
            } else {
                Some(ir::NodeAccessPlan::OrderedRange {
                    index: index.clone(),
                    key: key.clone(),
                    iteration: iteration_for(key, required),
                    scope: scope.clone(),
                })
            }
        }
        ir::NodeAccessPlan::Intersect(children) if source.is_secondary_set_eligible() => {
            fn flatten(source: &ir::NodeAccessSourcePlan, out: &mut Vec<ir::NodeAccessSourcePlan>) {
                match source.as_ref() {
                    ir::NodeAccessPlan::Intersect(children) => {
                        for child in children {
                            flatten(child, out);
                        }
                    }
                    _ => out.push(source.clone()),
                }
            }
            let mut flattened = Vec::new();
            for child in children {
                flatten(child, &mut flattened);
            }
            if let Some(selected) = flattened.iter().position(|child| matches!(child.as_ref(), ir::NodeAccessPlan::RangeIndex { key, .. } if key.property == required.property)) {
                let driver = ordered_node_source(flattened.remove(selected).as_ref(), required, indexes)?;
                flattened.insert(0, ir::NodeAccessSourcePlan::from_unfiltered(driver));
                return Some(ir::NodeAccessPlan::Intersect(
                    ir::AtLeast::try_from_vec(flattened)
                        .expect("flattening preserves intersection arity"),
                ));
            }
            let label = ir::NodeAccessSourcePlan::from_unfiltered(source.clone())
                .common_label()?
                .clone();
            let (index, key, iteration) = select_node_range_index(indexes, &label, required)?;
            Some(ir::NodeAccessPlan::OrderedRange {
                index,
                key,
                iteration,
                scope: Box::new(ir::NodeAccessSourcePlan::from_unfiltered(source.clone())),
            })
        }
        ir::NodeAccessPlan::LabelScan { label } => {
            let (index, key, iteration) = select_node_range_index(indexes, label, required)?;
            Some(ir::NodeAccessPlan::OrderedRange {
                index,
                key,
                iteration,
                scope: Box::new(ir::NodeAccessSourcePlan::from_unfiltered(source.clone())),
            })
        }
        source
            if source.is_secondary_set_eligible()
                && !matches!(source, ir::NodeAccessPlan::Empty) =>
        {
            let scope = ir::NodeAccessSourcePlan::from_unfiltered(source.clone());
            let label = scope.common_label()?.clone();
            let (index, key, iteration) = select_node_range_index(indexes, &label, required)?;
            Some(ir::NodeAccessPlan::OrderedRange {
                index,
                key,
                iteration,
                scope: Box::new(scope),
            })
        }
        _ => None,
    }
}

fn ordered_edge_source(
    source: &ir::EdgeAccessPlan,
    required: &ir::OrderKey,
    indexes: &catalog::IndexCatalogSnapshot,
) -> Option<ir::EdgeAccessPlan> {
    match source {
        ir::EdgeAccessPlan::RangeIndex {
            index, key, range, ..
        } if key.property == required.property => Some(ir::EdgeAccessPlan::RangeIndex {
            index: index.clone(),
            key: key.clone(),
            range: range.clone(),
            iteration: iteration_for(key, required),
        }),
        ir::EdgeAccessPlan::RangeIndex { .. } => None,
        ir::EdgeAccessPlan::OrderedRange {
            index, key, scope, ..
        } if key.property == required.property => {
            if let Some((best_index, best_key, best_iteration)) =
                select_edge_range_index(indexes, &key.label, required)
            {
                Some(ir::EdgeAccessPlan::OrderedRange {
                    index: best_index,
                    key: best_key,
                    iteration: best_iteration,
                    scope: scope.clone(),
                })
            } else {
                Some(ir::EdgeAccessPlan::OrderedRange {
                    index: index.clone(),
                    key: key.clone(),
                    iteration: iteration_for(key, required),
                    scope: scope.clone(),
                })
            }
        }
        ir::EdgeAccessPlan::Intersect(children) if source.is_secondary_set_eligible() => {
            fn flatten(source: &ir::EdgeAccessSourcePlan, out: &mut Vec<ir::EdgeAccessSourcePlan>) {
                match source.as_ref() {
                    ir::EdgeAccessPlan::Intersect(children) => {
                        for child in children {
                            flatten(child, out);
                        }
                    }
                    _ => out.push(source.clone()),
                }
            }
            let mut flattened = Vec::new();
            for child in children {
                flatten(child, &mut flattened);
            }
            if let Some(selected) = flattened.iter().position(|child| matches!(child.as_ref(), ir::EdgeAccessPlan::RangeIndex { key, .. } if key.property == required.property)) {
                let driver = ordered_edge_source(flattened.remove(selected).as_ref(), required, indexes)?;
                flattened.insert(0, ir::EdgeAccessSourcePlan::from_unfiltered(driver));
                return Some(ir::EdgeAccessPlan::Intersect(
                    ir::AtLeast::try_from_vec(flattened)
                        .expect("flattening preserves intersection arity"),
                ));
            }
            let label = ir::EdgeAccessSourcePlan::from_unfiltered(source.clone())
                .common_label()?
                .clone();
            let (index, key, iteration) = select_edge_range_index(indexes, &label, required)?;
            Some(ir::EdgeAccessPlan::OrderedRange {
                index,
                key,
                iteration,
                scope: Box::new(ir::EdgeAccessSourcePlan::from_unfiltered(source.clone())),
            })
        }
        ir::EdgeAccessPlan::LabelScan { label } => {
            let (index, key, iteration) = select_edge_range_index(indexes, label, required)?;
            Some(ir::EdgeAccessPlan::OrderedRange {
                index,
                key,
                iteration,
                scope: Box::new(ir::EdgeAccessSourcePlan::from_unfiltered(source.clone())),
            })
        }
        source
            if source.is_secondary_set_eligible()
                && !matches!(source, ir::EdgeAccessPlan::Empty) =>
        {
            let scope = ir::EdgeAccessSourcePlan::from_unfiltered(source.clone());
            let label = scope.common_label()?.clone();
            let (index, key, iteration) = select_edge_range_index(indexes, &label, required)?;
            Some(ir::EdgeAccessPlan::OrderedRange {
                index,
                key,
                iteration,
                scope: Box::new(scope),
            })
        }
        _ => None,
    }
}
