//! Source access physical contracts.
//!
//! This facade keeps the rule-facing access contract API stable while shared
//! source costing and node/edge source adapters evolve independently.

mod edge;
mod node;
mod shared;

use crate::{context, cost, ir, logical};

use super::contract::AccessPhysicalContract;

pub(in crate::rules) fn access_path_contract(
    access: &logical::AccessPath,
    storage: &cost::StorageCostProfile,
    stats: &context::StatsSnapshot,
) -> AccessPhysicalContract {
    access_path_contract_with_demand(access, None, storage, stats)
}

pub(in crate::rules) fn access_path_contract_with_demand(
    access: &logical::AccessPath,
    demand_limit: Option<u64>,
    storage: &cost::StorageCostProfile,
    stats: &context::StatsSnapshot,
) -> AccessPhysicalContract {
    let mut contract = match access {
        logical::AccessPath::Node(path) => {
            node::node_access_contract(path.source().as_ref(), storage, stats)
        }
        logical::AccessPath::Edge(path) => {
            edge::edge_access_contract(path.source().as_ref(), storage, stats)
        }
    };
    let Some(limit) = demand_limit else {
        return contract;
    };
    match access {
        logical::AccessPath::Node(path) => {
            if let ir::NodeAccessPlan::OrderedRange {
                key,
                iteration,
                scope,
                ..
            } = path.source().as_ref()
            {
                let is_label_scope = matches!(
                    scope.as_ref().as_ref(),
                    ir::NodeAccessPlan::LabelScan { .. }
                );
                let scope_contract = node::node_access_contract(scope.as_ref(), storage, stats);
                let label_rows = stats
                    .node_label_cardinality
                    .get(&key.label)
                    .copied()
                    .map_or(storage.default_unknown_scan_rows, cost::EstimatedRows::rows);
                let (cost, rows) = shared::ordered_range_cost(
                    key,
                    *iteration,
                    is_label_scope,
                    &scope_contract,
                    label_rows,
                    Some(limit),
                    storage,
                );
                contract.cost = cost;
                contract.estimated_rows = rows;
            }
        }
        logical::AccessPath::Edge(path) => {
            if let ir::EdgeAccessPlan::OrderedRange {
                key,
                iteration,
                scope,
                ..
            } = path.source().as_ref()
            {
                let is_label_scope = matches!(
                    scope.as_ref().as_ref(),
                    ir::EdgeAccessPlan::LabelScan { .. }
                );
                let scope_contract = edge::edge_access_contract(scope.as_ref(), storage, stats);
                let label_rows = stats
                    .edge_label_cardinality
                    .get(&key.label)
                    .copied()
                    .map_or(storage.default_unknown_scan_rows, cost::EstimatedRows::rows);
                let (cost, rows) = shared::ordered_range_cost(
                    key,
                    *iteration,
                    is_label_scope,
                    &scope_contract,
                    label_rows,
                    Some(limit),
                    storage,
                );
                contract.cost = cost;
                contract.estimated_rows = rows;
            }
        }
    }
    contract
}

#[cfg(test)]
pub(in crate::rules) use edge::edge_access_contract;
#[cfg(test)]
pub(in crate::rules) use node::node_access_contract;
