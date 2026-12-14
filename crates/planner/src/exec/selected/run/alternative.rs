//! Ordinary selected executable alternative root contract.

use super::super::family::SelectedExecutableAlternativeFamily;
use super::super::physical::SelectedPhysicalPlan;
use super::super::provenance::SelectedRootProvenance;
use super::super::SelectedAlternativeConstructionError;
use crate::{logical, physical};

/// Selected executable root around a physical alternative and its logical
/// contract.
#[derive(Debug, Clone, PartialEq)]
pub struct SelectedExecutableAlternativeRoot {
    /// Logical expression that produced the selected physical alternative.
    source_expr: logical::LogicalExpr,
    /// Classified ordinary executable family.
    family: SelectedExecutableAlternativeFamily,
    /// How this selected root was produced.
    provenance: SelectedRootProvenance,
    /// Selected physical implementation.
    alternative: SelectedPhysicalPlan,
}

impl SelectedExecutableAlternativeRoot {
    pub(in crate::exec::selected) fn new_classified(
        source_expr: logical::LogicalExpr,
        alternative: physical::PhysicalAlternative,
        provenance: SelectedRootProvenance,
        family: SelectedExecutableAlternativeFamily,
    ) -> Result<Self, SelectedAlternativeConstructionError> {
        match SelectedExecutableAlternativeFamily::try_classify(&source_expr, &alternative.expr) {
            Ok(actual) if actual == family => Ok(Self {
                source_expr,
                family,
                provenance,
                alternative: alternative.into(),
            }),
            Ok(_) => Err(SelectedAlternativeConstructionError::ClassifiedFamilyMismatch),
            Err(error) => Err(error),
        }
    }

    /// Classified ordinary executable family.
    #[cfg(test)]
    pub(crate) const fn family(&self) -> SelectedExecutableAlternativeFamily {
        self.family
    }

    /// How this selected root was produced.
    pub const fn provenance(&self) -> &SelectedRootProvenance {
        &self.provenance
    }

    pub(in crate::exec::selected) fn into_parts(
        self,
    ) -> (
        logical::LogicalExpr,
        SelectedExecutableAlternativeFamily,
        SelectedRootProvenance,
        SelectedPhysicalPlan,
    ) {
        (
            self.source_expr,
            self.family,
            self.provenance,
            self.alternative,
        )
    }
}
