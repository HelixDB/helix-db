//! Default planner scalability fixture matrix.

use crate::exec;

use super::{fixtures, metrics};

/// Default planning scalability fixtures shared by tests and benchmarks.
pub fn default_planning_scalability_fixtures() -> Vec<fixtures::PlanScalabilityFixture> {
    [
        (fixtures::PlanningScalabilityShape::WideBooleanPredicates, 8),
        (
            fixtures::PlanningScalabilityShape::WideBooleanPredicates,
            32,
        ),
        (
            fixtures::PlanningScalabilityShape::WideBooleanPredicates,
            64,
        ),
        (fixtures::PlanningScalabilityShape::ManyAvailableIndexes, 64),
        (
            fixtures::PlanningScalabilityShape::ManyAvailableIndexes,
            256,
        ),
        (
            fixtures::PlanningScalabilityShape::ManyAvailableIndexes,
            1024,
        ),
        (fixtures::PlanningScalabilityShape::BatchedRootReuse, 8),
        (fixtures::PlanningScalabilityShape::BatchedRootReuse, 64),
        (fixtures::PlanningScalabilityShape::BatchedRootReuse, 256),
        (fixtures::PlanningScalabilityShape::ForEachBodyRootReuse, 8),
        (fixtures::PlanningScalabilityShape::ForEachBodyRootReuse, 64),
        (
            fixtures::PlanningScalabilityShape::ForEachBodyRootReuse,
            256,
        ),
        (fixtures::PlanningScalabilityShape::DeepTraversalChain, 4),
        (fixtures::PlanningScalabilityShape::DeepTraversalChain, 16),
        (fixtures::PlanningScalabilityShape::DeepTraversalChain, 32),
        (fixtures::PlanningScalabilityShape::ManyMemoAlternatives, 8),
        (fixtures::PlanningScalabilityShape::ManyMemoAlternatives, 32),
        (fixtures::PlanningScalabilityShape::ManyMemoAlternatives, 64),
        (
            fixtures::PlanningScalabilityShape::OverLimitIndexDisjunction,
            128,
        ),
        (
            fixtures::PlanningScalabilityShape::OverLimitIndexDisjunction,
            512,
        ),
        (fixtures::PlanningScalabilityShape::BranchHeavyQueries, 4),
        (fixtures::PlanningScalabilityShape::BranchHeavyQueries, 8),
        (fixtures::PlanningScalabilityShape::BranchHeavyQueries, 16),
        (
            fixtures::PlanningScalabilityShape::OrderedRangeWindowPushdown,
            8,
        ),
        (
            fixtures::PlanningScalabilityShape::OrderedRangeWindowPushdown,
            32,
        ),
        (
            fixtures::PlanningScalabilityShape::OrderedRangeWindowPushdown,
            64,
        ),
        (fixtures::PlanningScalabilityShape::MutationHeavyBatches, 8),
        (fixtures::PlanningScalabilityShape::MutationHeavyBatches, 32),
        (fixtures::PlanningScalabilityShape::MutationHeavyBatches, 64),
        (
            fixtures::PlanningScalabilityShape::SearchIndexDdlWorkloads,
            8,
        ),
        (
            fixtures::PlanningScalabilityShape::SearchIndexDdlWorkloads,
            32,
        ),
        (
            fixtures::PlanningScalabilityShape::SearchIndexDdlWorkloads,
            64,
        ),
        (
            fixtures::PlanningScalabilityShape::RuntimeDerivedMixedQueries,
            4,
        ),
        (
            fixtures::PlanningScalabilityShape::RuntimeDerivedMixedQueries,
            8,
        ),
        (
            fixtures::PlanningScalabilityShape::RuntimeDerivedMixedQueries,
            16,
        ),
    ]
    .into_iter()
    .map(|(shape, scale)| {
        fixtures::PlanScalabilityFixture::new(shape, scale)
            .expect("default fixture scale is positive")
    })
    .collect()
}

/// Plan every default fixture and enforce deterministic metric thresholds.
pub fn check_default_planning_scalability_fixtures(
) -> Result<Vec<exec::ExecutablePlan>, metrics::PlanningRegressionError> {
    default_planning_scalability_fixtures()
        .into_iter()
        .map(|fixture| fixture.case().plan_checked())
        .collect()
}

#[cfg(test)]
mod tests;
