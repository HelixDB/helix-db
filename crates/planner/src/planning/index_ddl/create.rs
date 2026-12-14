//! Create-index DDL payload validation facade.
//!
//! Secondary and search indexes have different create-time invariants:
//! equality/range indexes own uniqueness/direction while vector/text indexes
//! own dimensions, metrics, and tenant scope. Each AST index family maps to
//! its create spec here, over the name and scope validators in `shared`.

use helix_ast::index::IndexSpec;

use super::shared;
use crate::{catalog, error, ir};

pub(in crate::planning) fn index_ddl_create_spec(
    spec: &IndexSpec,
) -> Result<ir::IndexDdlCreateSpec, error::PlannerError> {
    match spec {
        IndexSpec::NodeEquality {
            label,
            property,
            unique,
        } => Ok(ir::IndexDdlCreateSpec::NodeEquality {
            key: shared::scoped_property_key(label, property)?,
            uniqueness: shared::index_uniqueness(*unique),
        }),
        IndexSpec::NodeRange {
            label,
            property,
            direction,
        } => Ok(ir::IndexDdlCreateSpec::NodeRange {
            key: shared::scoped_property_direction_key(label, property, *direction)?,
        }),
        IndexSpec::EdgeEquality { label, property } => Ok(ir::IndexDdlCreateSpec::EdgeEquality {
            key: shared::scoped_property_key(label, property)?,
            uniqueness: catalog::IndexUniqueness::NonUnique,
        }),
        IndexSpec::EdgeUniqueEquality { label, property } => {
            Ok(ir::IndexDdlCreateSpec::EdgeEquality {
                key: shared::scoped_property_key(label, property)?,
                uniqueness: catalog::IndexUniqueness::Unique,
            })
        }
        IndexSpec::EdgeRange {
            label,
            property,
            direction,
        } => Ok(ir::IndexDdlCreateSpec::EdgeRange {
            key: shared::scoped_property_direction_key(label, property, *direction)?,
        }),
        IndexSpec::NodeVector {
            label,
            property,
            dimension,
            metric,
            tenant_property,
        } => Ok(ir::IndexDdlCreateSpec::NodeVector {
            key: shared::scoped_property_key(label, property)?,
            dimension: ir::VectorIndexDimension::from_non_zero(*dimension),
            metric: shared::vector_index_metric(*metric),
            scope: shared::search_scope(tenant_property)?,
        }),
        IndexSpec::NodeText {
            label,
            property,
            tenant_property,
        } => Ok(ir::IndexDdlCreateSpec::NodeText {
            key: shared::scoped_property_key(label, property)?,
            scope: shared::search_scope(tenant_property)?,
        }),
        IndexSpec::EdgeVector {
            label,
            property,
            dimension,
            metric,
            tenant_property,
        } => Ok(ir::IndexDdlCreateSpec::EdgeVector {
            key: shared::scoped_property_key(label, property)?,
            dimension: ir::VectorIndexDimension::from_non_zero(*dimension),
            metric: shared::vector_index_metric(*metric),
            scope: shared::search_scope(tenant_property)?,
        }),
        IndexSpec::EdgeText {
            label,
            property,
            tenant_property,
        } => Ok(ir::IndexDdlCreateSpec::EdgeText {
            key: shared::scoped_property_key(label, property)?,
            scope: shared::search_scope(tenant_property)?,
        }),
        IndexSpec::NodeSubstring { label, source } => Ok(ir::IndexDdlCreateSpec::NodeSubstring {
            label: shared::label(label)?,
            source: shared::substring_source(source)?,
        }),
        IndexSpec::EdgeSubstring { label, source } => Ok(ir::IndexDdlCreateSpec::EdgeSubstring {
            label: shared::label(label)?,
            source: shared::substring_source(source)?,
        }),
    }
}

#[cfg(test)]
mod tests;
