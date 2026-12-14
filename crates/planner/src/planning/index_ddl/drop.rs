//! Drop-index DDL payload validation facade.
//!
//! Drop specs keep only index identity fields, so create-only attributes cannot
//! bleed into drop payloads.

use helix_ast::index::IndexSpec;

use super::shared;
use crate::{catalog, error, ir};

pub(in crate::planning) fn index_ddl_drop_spec(
    spec: &IndexSpec,
) -> Result<ir::IndexDdlDropSpec, error::PlannerError> {
    match spec {
        IndexSpec::NodeEquality {
            label,
            property,
            unique,
        } => Ok(ir::IndexDdlDropSpec::NodeEquality {
            key: shared::scoped_property_key(label, property)?,
            uniqueness: shared::index_uniqueness(*unique),
        }),
        IndexSpec::NodeRange {
            label,
            property,
            direction,
        } => Ok(ir::IndexDdlDropSpec::NodeRange {
            key: shared::scoped_property_direction_key(label, property, *direction)?,
        }),
        IndexSpec::EdgeEquality { label, property } => Ok(ir::IndexDdlDropSpec::EdgeEquality {
            key: shared::scoped_property_key(label, property)?,
            uniqueness: catalog::IndexUniqueness::NonUnique,
        }),
        IndexSpec::EdgeUniqueEquality { label, property } => {
            Ok(ir::IndexDdlDropSpec::EdgeEquality {
                key: shared::scoped_property_key(label, property)?,
                uniqueness: catalog::IndexUniqueness::Unique,
            })
        }
        IndexSpec::EdgeRange {
            label,
            property,
            direction,
        } => Ok(ir::IndexDdlDropSpec::EdgeRange {
            key: shared::scoped_property_direction_key(label, property, *direction)?,
        }),
        IndexSpec::NodeVector {
            label, property, ..
        } => Ok(ir::IndexDdlDropSpec::NodeVector {
            key: shared::scoped_property_key(label, property)?,
        }),
        IndexSpec::NodeText {
            label, property, ..
        } => Ok(ir::IndexDdlDropSpec::NodeText {
            key: shared::scoped_property_key(label, property)?,
        }),
        IndexSpec::EdgeVector {
            label, property, ..
        } => Ok(ir::IndexDdlDropSpec::EdgeVector {
            key: shared::scoped_property_key(label, property)?,
        }),
        IndexSpec::EdgeText {
            label, property, ..
        } => Ok(ir::IndexDdlDropSpec::EdgeText {
            key: shared::scoped_property_key(label, property)?,
        }),
        IndexSpec::NodeSubstring { label, source } => Ok(ir::IndexDdlDropSpec::NodeSubstring {
            label: shared::label(label)?,
            source: shared::substring_source(source)?,
        }),
        IndexSpec::EdgeSubstring { label, source } => Ok(ir::IndexDdlDropSpec::EdgeSubstring {
            label: shared::label(label)?,
            source: shared::substring_source(source)?,
        }),
    }
}

#[cfg(test)]
mod tests;
