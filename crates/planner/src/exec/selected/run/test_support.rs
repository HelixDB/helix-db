//! Test-only constructors for selected alternative roots. Production builds
//! these roots through their already-classified family.

use super::super::family::SelectedExecutableAlternativeFamily;
use super::super::provenance::{test_selected_root_provenance, SelectedRootProvenance};
use super::super::SelectedAlternativeConstructionError;
use super::alternative::SelectedExecutableAlternativeRoot;
use super::root::SelectedExecutableRunRoot;
use crate::{logical, physical};

impl SelectedExecutableRunRoot {
    /// Build an ordinary selected physical alternative root.
    pub fn alternative(
        source_expr: logical::LogicalExpr,
        alternative: physical::PhysicalAlternative,
    ) -> Self {
        Self::alternative_with_provenance(source_expr, alternative, test_selected_root_provenance())
    }

    /// Build an ordinary selected physical alternative root with provenance.
    pub fn alternative_with_provenance(
        source_expr: logical::LogicalExpr,
        alternative: physical::PhysicalAlternative,
        provenance: SelectedRootProvenance,
    ) -> Self {
        Self::try_alternative_with_provenance(source_expr, alternative, provenance)
            .expect("selected executable alternative root must be an executable ordinary family")
    }

    /// Try to build an ordinary selected physical alternative root with
    /// provenance, rejecting unsupported logical/physical pairs.
    pub fn try_alternative_with_provenance(
        source_expr: logical::LogicalExpr,
        alternative: physical::PhysicalAlternative,
        provenance: SelectedRootProvenance,
    ) -> Result<Self, SelectedAlternativeConstructionError> {
        SelectedExecutableAlternativeRoot::new(source_expr, alternative, provenance)
            .map(Box::new)
            .map(Self::Alternative)
    }
}

impl SelectedExecutableAlternativeRoot {
    /// Build a selected ordinary alternative root after classifying its
    /// logical/physical pair.
    pub fn new(
        source_expr: logical::LogicalExpr,
        alternative: physical::PhysicalAlternative,
        provenance: SelectedRootProvenance,
    ) -> Result<Self, SelectedAlternativeConstructionError> {
        let family =
            SelectedExecutableAlternativeFamily::try_classify(&source_expr, &alternative.expr)?;
        Self::new_classified(source_expr, alternative, provenance, family)
    }
}
