//! Residual-filter source physical contracts.

use super::super::super::contract::AccessPhysicalContract;
use crate::cost;

pub(super) fn scan_then_filter_contract(
    contract: AccessPhysicalContract,
    residual: &crate::ir::PredicatePlan,
    storage: &cost::StorageCostProfile,
) -> AccessPhysicalContract {
    AccessPhysicalContract::new(
        contract.access,
        contract.delivered,
        contract
            .cost
            .serial(storage.residual_filter(residual.as_ref(), contract.estimated_rows)),
        contract.estimated_rows,
    )
}

/// A substring filter delivers what its scope delivers, priced as the scan
/// it may choose at runtime.
pub(super) fn substring_filter_contract(
    contract: AccessPhysicalContract,
    residual: &crate::ir::PredicatePlan,
    storage: &cost::StorageCostProfile,
) -> AccessPhysicalContract {
    let filtered = scan_then_filter_contract(contract, residual, storage);
    AccessPhysicalContract::new(
        crate::physical::PhysicalAccess::SubstringFilter,
        filtered.delivered,
        filtered.cost,
        filtered.estimated_rows,
    )
}
