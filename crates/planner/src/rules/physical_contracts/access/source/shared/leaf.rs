//! Leaf access-source physical contracts.

use super::super::super::contract::AccessPhysicalContract;
use super::super::super::{
    delivered::{access_delivered_close, access_delivered_with, with_key_locality, with_ordering},
    estimates::{
        equality_index_rows, search_cardinality, search_estimated_rows, stats_rows,
        unique_equality_rows,
    },
    kv::{point_ids_access_contract, unbounded_range_access},
};
use super::family::{AccessSourceFamily, EqualityIndexKind};
use crate::{catalog, cost, exec, ir, physical, properties};

pub(super) fn empty_access_contract(element: properties::ElementKind) -> AccessPhysicalContract {
    AccessPhysicalContract::new_secondary(
        physical::PhysicalAccess::Empty,
        access_delivered_with(element, properties::CardinalityBounds::exact(0)),
        cost::CostVector::ZERO,
        cost::CostVector::ZERO,
        cost::EstimatedRows::ZERO,
    )
}

pub(super) fn point_ids_contract<F>(
    ids: &ir::ElementIds,
    storage: &cost::StorageCostProfile,
) -> AccessPhysicalContract
where
    F: AccessSourceFamily,
{
    let (access, cost) = point_ids_access_contract(F::point_keyspace(), ids, storage);
    let rows = cost::EstimatedRows::rows(ids.as_ref().len() as u64);
    AccessPhysicalContract::new(
        access,
        // A listed ID may name no element, so no row is guaranteed.
        access_delivered_with(
            F::element(),
            properties::CardinalityBounds::zero_to(Some(ids.as_ref().len())),
        ),
        cost,
        rows,
    )
}

pub(super) fn runtime_input_contract(
    element: properties::ElementKind,
    storage: &cost::StorageCostProfile,
) -> AccessPhysicalContract {
    AccessPhysicalContract::new(
        physical::PhysicalAccess::RuntimeInput,
        super::super::super::super::support::access_delivered(element),
        storage.source_inject(),
        storage.default_unknown_scan_rows,
    )
}

pub(super) fn all_scan_contract<F>(
    element: properties::ElementKind,
    storage: &cost::StorageCostProfile,
) -> AccessPhysicalContract
where
    F: AccessSourceFamily,
{
    AccessPhysicalContract::new(
        unbounded_range_access(F::all_scan_keyspace()),
        super::super::super::super::support::access_delivered(element),
        storage.element_scan(storage.default_unknown_scan_rows),
        storage.default_unknown_scan_rows,
    )
}

pub(super) fn label_scan_contract(
    element: properties::ElementKind,
    cardinality: Option<u64>,
    storage: &cost::StorageCostProfile,
) -> AccessPhysicalContract {
    let rows = stats_rows(cardinality, storage);
    AccessPhysicalContract::new(
        physical::PhysicalAccess::LabelScan,
        access_delivered_close(element),
        storage.label_scan(rows),
        rows,
    )
}

pub(super) struct EqualityIndexContractInput<'a> {
    pub(super) access: physical::PhysicalAccess,
    pub(super) element: properties::ElementKind,
    pub(super) index_id: &'a ir::NonEmptyString,
    pub(super) key: &'a catalog::ScopedPropertyKey,
    pub(super) cardinality: Option<u64>,
    pub(super) label_cardinality: Option<u64>,
    pub(super) kind: EqualityIndexKind,
    pub(super) semantics: ir::EqualityIndexValueSemantics,
    pub(super) indexed_values: usize,
}

/// Contract of one equality lookup, or of a literal set read as one batch.
///
/// A literal set reads its indexed values in one batched lookup and, when it
/// holds null, the label rows outside the lane concurrently; each value is
/// estimated as one equality, bounded by the label.
pub(super) fn equality_index_contract(
    input: EqualityIndexContractInput<'_>,
    storage: &cost::StorageCostProfile,
) -> AccessPhysicalContract {
    let per_value = equality_rows(input.cardinality, input.kind, storage);
    let label_rows = input
        .label_cardinality
        .map_or(storage.default_unknown_scan_rows, cost::EstimatedRows::rows);
    // Several values together never exceed their label.
    let times = |rows: cost::EstimatedRows, values: usize| match values {
        0 | 1 => rows,
        values => {
            let rows = rows.as_rows().saturating_mul(values as u64);
            cost::EstimatedRows::rows(
                input
                    .label_cardinality
                    .map_or(rows, |label_rows| rows.min(label_rows)),
            )
        }
    };
    let null_branch =
        usize::from(input.semantics == ir::EqualityIndexValueSemantics::AuthoritativeNull);
    let rows = match input.semantics {
        ir::EqualityIndexValueSemantics::NonReflexive => cost::EstimatedRows::ZERO,
        ir::EqualityIndexValueSemantics::Indexed
        | ir::EqualityIndexValueSemantics::AuthoritativeNull
        | ir::EqualityIndexValueSemantics::RuntimeDependent => {
            times(per_value, input.indexed_values + null_branch)
        }
    };
    let indexed_cost = match (input.indexed_values, input.kind) {
        (0, _) => cost::CostVector::ZERO,
        (1, EqualityIndexKind::Unique) => storage.unique_equality_lookup(per_value),
        (1, EqualityIndexKind::NonUnique) => storage.bitmap_equality_lookup(per_value),
        (values, EqualityIndexKind::Unique) => storage.unique_equality_batch(
            crate::properties::PositiveUsize::at_least_one(values),
            times(per_value, values),
        ),
        (values, EqualityIndexKind::NonUnique) => storage.bitmap_equality_batch(
            crate::properties::PositiveUsize::at_least_one(values),
            times(per_value, values),
        ),
    };
    let id_cost = match input.semantics {
        ir::EqualityIndexValueSemantics::NonReflexive => cost::CostVector::ZERO,
        ir::EqualityIndexValueSemantics::AuthoritativeNull => {
            storage.parallel_reads(&[storage.null_equality_scan(label_rows), indexed_cost])
        }
        ir::EqualityIndexValueSemantics::Indexed
        | ir::EqualityIndexValueSemantics::RuntimeDependent => indexed_cost,
    };
    let cardinality = match (input.semantics, input.kind) {
        (ir::EqualityIndexValueSemantics::NonReflexive, _) => {
            properties::CardinalityBounds::exact(0)
        }
        (ir::EqualityIndexValueSemantics::Indexed, EqualityIndexKind::Unique) => {
            properties::CardinalityBounds::zero_to(Some(input.indexed_values))
        }
        (ir::EqualityIndexValueSemantics::Indexed, EqualityIndexKind::NonUnique)
        | (
            ir::EqualityIndexValueSemantics::AuthoritativeNull
            | ir::EqualityIndexValueSemantics::RuntimeDependent,
            _,
        ) => properties::CardinalityBounds::unknown(),
    };
    let delivered = with_key_locality(
        access_delivered_with(input.element, cardinality),
        properties::KeyLocality::Close,
    );
    let contract = AccessPhysicalContract::new_secondary(
        input.access,
        delivered,
        id_cost,
        storage.secondary_row_materialization(rows),
        rows,
    );
    // Only a single indexed value joins a same-key union's batch; a literal
    // set is already one.
    if input.semantics == ir::EqualityIndexValueSemantics::Indexed && input.indexed_values == 1 {
        contract.with_batchable_equality(
            input.index_id.clone(),
            input.key.clone(),
            match input.kind {
                EqualityIndexKind::Unique => catalog::IndexUniqueness::Unique,
                EqualityIndexKind::NonUnique => catalog::IndexUniqueness::NonUnique,
            },
        )
    } else {
        contract
    }
}

fn equality_rows(
    cardinality: Option<u64>,
    kind: EqualityIndexKind,
    storage: &cost::StorageCostProfile,
) -> cost::EstimatedRows {
    match kind {
        EqualityIndexKind::Unique => unique_equality_rows(cardinality, storage),
        EqualityIndexKind::NonUnique => equality_index_rows(cardinality, storage),
    }
}

pub(super) fn range_index_contract(
    element: properties::ElementKind,
    key: &catalog::ScopedPropertyDirectionKey,
    iteration: crate::ir::RangeScanIteration,
    cardinality: Option<u64>,
    storage: &cost::StorageCostProfile,
) -> AccessPhysicalContract {
    let rows = cardinality.map_or(storage.default_range_index_rows, cost::EstimatedRows::rows);
    AccessPhysicalContract::new_secondary(
        physical::PhysicalAccess::RangeIndex,
        with_ordering(
            access_delivered_close(element),
            exec::range_ordering(key, iteration),
        ),
        storage
            .ordered_range_scan(rows, iteration)
            .serial(storage.authoritative_verification(rows)),
        storage.secondary_row_materialization(rows),
        rows,
    )
    .with_range_iteration(iteration)
}

pub(in crate::rules::physical_contracts::access) fn ordered_range_cost(
    key: &catalog::ScopedPropertyDirectionKey,
    iteration: crate::ir::RangeScanIteration,
    is_label_scope: bool,
    scope_contract: &AccessPhysicalContract,
    label_rows: cost::EstimatedRows,
    demand_limit: Option<u64>,
    storage: &cost::StorageCostProfile,
) -> (cost::CostVector, cost::EstimatedRows) {
    let scope_rows = scope_contract.estimated_rows;
    let label_count = label_rows.as_rows().max(scope_rows.as_rows()).max(1);
    let target_count = match demand_limit {
        Some(limit) => limit.min(scope_rows.as_rows()),
        None => scope_rows.as_rows(),
    };
    let target_rows = cost::EstimatedRows::rows(target_count);
    let scanned_count = if is_label_scope {
        target_count.min(label_count)
    } else if scope_rows.as_rows() == 0 || target_count == 0 {
        0
    } else {
        let ratio = (u128::from(target_count) * u128::from(label_count))
            .div_ceil(u128::from(scope_rows.as_rows()));
        (ratio.min(u128::from(u64::MAX)) as u64).min(label_count)
    };
    let scanned_rows = cost::EstimatedRows::rows(scanned_count);
    let effective_direction = iteration.effective_direction(key.direction);
    let prep_cost = match effective_direction {
        helix_ast::index::RangeIndexDirection::Desc => {
            if is_label_scope {
                if demand_limit.is_some() {
                    cost::CostVector::ZERO
                } else {
                    storage.bitmap_equality_lookup(label_rows)
                }
            } else {
                scope_contract
                    .secondary_id_cost()
                    .unwrap_or(scope_contract.cost)
                    .serial(storage.secondary_set_operation(scanned_rows))
            }
        }
        helix_ast::index::RangeIndexDirection::Asc => {
            if is_label_scope {
                storage
                    .parallel_reads(&[
                        storage.bitmap_equality_lookup(label_rows),
                        storage.range_scan(label_rows),
                    ])
                    .serial(storage.secondary_set_operation(label_rows))
            } else {
                let scope_read = scope_contract
                    .secondary_id_cost()
                    .unwrap_or(scope_contract.cost);
                let direct_threshold = 4 * crate::cost::RECORD_BATCH_ROWS;
                if scope_rows.as_rows() <= direct_threshold {
                    scope_read
                        .serial(storage.authoritative_verification(scope_rows))
                        .serial(storage.secondary_set_operation(scanned_rows))
                } else {
                    storage
                        .parallel_reads(&[scope_read, storage.range_scan(label_rows)])
                        .serial(storage.secondary_set_operation(cost::EstimatedRows::rows(
                            label_count.saturating_add(scanned_count),
                        )))
                }
            }
        }
    };
    let range_cost = if target_count == 0 {
        cost::CostVector::ZERO
    } else {
        storage
            .ordered_range_scan(scanned_rows, iteration)
            .serial(storage.authoritative_verification(target_rows))
            .serial(storage.secondary_row_materialization(target_rows))
    };
    (prep_cost.serial(range_cost), target_rows)
}

pub(super) fn ordered_range_contract(
    element: properties::ElementKind,
    key: &catalog::ScopedPropertyDirectionKey,
    iteration: crate::ir::RangeScanIteration,
    is_label_scope: bool,
    scope_contract: AccessPhysicalContract,
    label_cardinality: Option<u64>,
    storage: &cost::StorageCostProfile,
) -> AccessPhysicalContract {
    let label_rows =
        label_cardinality.map_or(storage.default_unknown_scan_rows, cost::EstimatedRows::rows);
    let (cost, rows) = ordered_range_cost(
        key,
        iteration,
        is_label_scope,
        &scope_contract,
        label_rows,
        None,
        storage,
    );
    AccessPhysicalContract::new(
        physical::PhysicalAccess::OrderedRange,
        with_ordering(
            access_delivered_with(element, scope_contract.delivered.cardinality),
            exec::range_ordering(key, iteration),
        ),
        cost,
        rows,
    )
}

pub(super) fn search_contract(
    element: properties::ElementKind,
    access: physical::PhysicalAccess,
    k: &ir::SearchLimitPlan,
    storage: &cost::StorageCostProfile,
) -> AccessPhysicalContract {
    let rows = search_estimated_rows(k, storage);
    AccessPhysicalContract::new(
        access,
        access_delivered_with(element, search_cardinality(k)),
        storage.range_scan(rows),
        rows,
    )
}

/// Hybrid search source: both arms read concurrently, then one sort fuses
/// their union. Rows and cost count an expression `k` as
/// [`ir::MAX_SEARCH_RESULT_COUNT`]; the delivered cardinality only uses the
/// all-literal [`ir::HybridSearchPlan::hard_upper_bound`].
pub(super) fn hybrid_search_contract(
    element: properties::ElementKind,
    plan: &ir::HybridSearchPlan,
    storage: &cost::StorageCostProfile,
) -> AccessPhysicalContract {
    let arm_rows = plan.arms().map(ir::RankArmRef::result_ceiling);
    let reads = arm_rows.map(|rows| storage.range_scan(cost::EstimatedRows::rows(rows as u64)));
    let fused = cost::EstimatedRows::rows(arm_rows.iter().sum::<usize>() as u64);
    AccessPhysicalContract::new(
        physical::PhysicalAccess::HybridSearch,
        // Fusion ranks both arms' full lists before emitting any row.
        properties::DeliveredProperties {
            materialization: properties::Materialization::Materialized,
            ..with_ordering(
                access_delivered_with(
                    element,
                    properties::CardinalityBounds::zero_to(plan.hard_upper_bound()),
                ),
                properties::DeliveredOrdering::ByKeys(ir::HybridSearchPlan::output_order()),
            )
        },
        storage
            .parallel(&reads, properties::PositiveUsize::at_least_one(reads.len()))
            .serial(storage.explicit_sort(fused)),
        cost::EstimatedRows::rows(plan.estimated_rows() as u64),
    )
}
