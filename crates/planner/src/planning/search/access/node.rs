//! Node search access builders.

use helix_ast::expr::StreamBound;
use helix_ast::value::PropertyInput;

use super::super::{input, lookup, non_empty};
use super::metadata;
use crate::{catalog, error, ir};

/// Build a node vector-search access plan.
pub fn node_vector_search(
    indexes: &catalog::IndexCatalogSnapshot,
    label: &str,
    property: &str,
    tenant_value: Option<&PropertyInput>,
    query_vector: &PropertyInput,
    k: &StreamBound,
) -> Result<ir::NodeAccessPlan, error::PlannerError> {
    let key = node_search_key(label, property)?;
    let index = lookup::vector_index(indexes, &catalog::SearchIndexKey::from(key.clone()))?;
    Ok(ir::NodeAccessPlan::VectorSearch {
        key,
        index: metadata::search_index_metadata(
            index.index_id,
            index.scope,
            tenant_value,
            catalog::SearchIndexKind::Vector,
        )?,
        query_vector: input::vector_query(query_vector)?,
        k: input::search_limit(catalog::SearchIndexKind::Vector, k)?,
    })
}

/// Build a node text-search access plan.
pub fn node_text_search(
    indexes: &catalog::IndexCatalogSnapshot,
    label: &str,
    property: &str,
    tenant_value: Option<&PropertyInput>,
    query_text: &PropertyInput,
    k: &StreamBound,
) -> Result<ir::NodeAccessPlan, error::PlannerError> {
    let key = node_search_key(label, property)?;
    let index = lookup::text_index(indexes, &catalog::SearchIndexKey::from(key.clone()))?;
    Ok(ir::NodeAccessPlan::TextSearch {
        key,
        index: metadata::search_index_metadata(
            index.index_id,
            index.scope,
            tenant_value,
            catalog::SearchIndexKind::Text,
        )?,
        query_text: input::text_query(query_text)?,
        k: input::search_limit(catalog::SearchIndexKind::Text, k)?,
    })
}

fn node_search_key(
    label: &str,
    property: &str,
) -> Result<catalog::NodeSearchIndexKey, error::PlannerError> {
    Ok(catalog::NodeSearchIndexKey::new(
        non_empty(label, ir::NameField::Label)?,
        non_empty(property, ir::NameField::Property)?,
    ))
}
