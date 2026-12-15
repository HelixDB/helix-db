//! Access delivered-property assembly.

use super::{cardinality, locality, ordering};
use crate::{ir, properties};

/// Point reads of `count` IDs: at most `count` rows, and possibly none,
/// since a listed ID may name no element.
pub(in crate::exec) fn element_point_delivered_properties(
    element: properties::ElementKind,
    count: usize,
) -> properties::DeliveredProperties {
    properties::DeliveredProperties {
        element: Some(element),
        cardinality: properties::CardinalityBounds::zero_to(Some(count)),
        key_locality: properties::KeyLocality::Close,
        ..properties::DeliveredProperties::default()
    }
}

pub(in crate::exec) fn node_access_delivered_properties(
    plan: &ir::NodeAccessPlan,
) -> properties::DeliveredProperties {
    access_delivered_properties(
        properties::ElementKind::Node,
        cardinality::node_access_hard_upper_bound(plan),
        ordering::range_ordering_from_node_access(plan),
        locality::access_key_locality_from_node_access(plan),
    )
}

pub(in crate::exec) fn edge_access_delivered_properties(
    plan: &ir::EdgeAccessPlan,
) -> properties::DeliveredProperties {
    access_delivered_properties(
        properties::ElementKind::Edge,
        cardinality::edge_access_hard_upper_bound(plan),
        ordering::range_ordering_from_edge_access(plan),
        locality::access_key_locality_from_edge_access(plan),
    )
}

fn access_delivered_properties(
    element: properties::ElementKind,
    hard_upper_bound: Option<usize>,
    ordering: properties::DeliveredOrdering,
    key_locality: properties::KeyLocality,
) -> properties::DeliveredProperties {
    properties::DeliveredProperties {
        element: Some(element),
        ordering,
        // No access guarantees rows: listed IDs may name no element.
        cardinality: properties::CardinalityBounds::zero_to(hard_upper_bound),
        key_locality,
        ..properties::DeliveredProperties::default()
    }
}
