//! Recursive selected executable run-root ADT.

use super::super::control_flow::{SelectedRootBranch, SelectedRootRepeat};
use super::super::count::SelectedRootCount;
use super::super::family::SelectedExecutableAlternativeFamily;
use super::super::index_ddl::SelectedRootIndexDdl;
use super::super::mutation::SelectedRootMutation;
use super::super::provenance::SelectedRootProvenance;
use super::super::root_stream::{SelectedRootPipeline, SelectedRootTerminalPlan};
use super::super::shortest_path::SelectedRootShortestPath;
use super::super::SelectedAlternativeConstructionError;
use super::alternative::SelectedExecutableAlternativeRoot;
use crate::{logical, physical};

/// Root-level selected run. Recursive payloads use this ADT so selected
/// wrappers cannot accidentally contain unselected compatibility children.
#[derive(Debug, Clone, PartialEq)]
pub enum SelectedExecutableRunRoot {
    /// Ordinary selected physical alternative.
    Alternative(Box<SelectedExecutableAlternativeRoot>),
    /// Selected root mutation with selected child input payloads where needed.
    Mutation(Box<SelectedRootMutation>),
    /// Selected root index-DDL barrier.
    IndexDdl(Box<SelectedRootIndexDdl>),
    /// Selected root branch with selected input and branch payloads.
    Branch(Box<SelectedRootBranch>),
    /// Selected root repeat with selected input and body payloads.
    Repeat(Box<SelectedRootRepeat>),
    /// Selected root shortest-path query.
    ShortestPath(Box<SelectedRootShortestPath>),
    /// Selected root-stream pipeline with a selected input root.
    Pipeline(Box<SelectedRootPipeline>),
    /// Selected root-stream terminal with a selected input root.
    Terminal(Box<SelectedRootTerminalPlan>),
    /// Selected exact cardinality program.
    Count(Box<SelectedRootCount>),
}

impl SelectedExecutableRunRoot {
    pub(crate) fn classified_alternative_with_provenance(
        source_expr: logical::LogicalExpr,
        alternative: physical::PhysicalAlternative,
        provenance: SelectedRootProvenance,
        family: SelectedExecutableAlternativeFamily,
    ) -> Result<Self, SelectedAlternativeConstructionError> {
        SelectedExecutableAlternativeRoot::new_classified(
            source_expr,
            alternative,
            provenance,
            family,
        )
        .map(Box::new)
        .map(Self::Alternative)
    }
}
