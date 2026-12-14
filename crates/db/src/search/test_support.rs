//! Index-row readers and writers that only tests call.
//!
//! Production reads and writes these rows through the interpreter and the
//! index lifecycle. Tests use the functions here to seed and inspect rows
//! directly, including the legacy secondary-index rows that migrations retire.

use std::borrow::Cow;

use bytes::Bytes;
use roaring::RoaringTreemap;
use slatedb::{DbReadOps, DbTransaction};

use crate::config::TextElementType;
use crate::encoding::indexes::equality::{
    EdgeDirection as EdgeEqualityDirection, EdgeEqualityIndexKey, EqualityIndexKey,
};
use crate::encoding::indexes::range::{
    scans::{EdgeRangeScanPrefix, GlobalEdgeRangeScanPrefix, RangeScanPrefix},
    EdgeRangeIndexKey, GlobalEdgeRangeIndexKey, RangeIndexDirection, RangeIndexKey,
};
use crate::encoding::indexes::{
    hash_property_name, hash_property_value, label, EdgeDirection as EdgeRangeDirection,
};
use crate::encoding::keys::scope::DataScope;
use crate::encoding::keys::EdgePropertyByIdKey;
use crate::encoding::property::decode_properties;
use crate::encoding::property::property::Property;
use crate::encoding::property::property_value::PropertyValue;
use crate::encoding::v2::keys::indexes::PropertyIndexKey;
use crate::encoding::v2::keys::{DataKey, DataKeyKind};
use crate::encoding::v2::values::indexes::SecondaryEqualityValue;
use crate::encoding::{EdgeId, NodeId};
use crate::error::HelixDbError;
use crate::index_lifecycle::repository::LabelRowLayout;
use crate::query_resources::bitmap;
use crate::transaction::Mutation;

/// Build a deterministic multitenant text index name.
pub(crate) fn text_tenant_index_name(
    element_type: TextElementType,
    label: &str,
    property: &str,
    tenant_property: &str,
    tenant_value: &PropertyValue,
) -> String {
    let label_hash = super::hash_index_component(label);
    let prop_hash = super::hash_index_component(property);
    let tenant_prop_hash = super::hash_index_component(tenant_property);
    let tenant_value_hash = super::hash_property_value_component(tenant_value);
    let prefix = match element_type {
        TextElementType::Node => 'n',
        TextElementType::Edge => 'e',
    };
    format!(
        "ftsmt:{}:{:016x}:{:016x}:{:016x}:{:016x}",
        prefix, label_hash, prop_hash, tenant_prop_hash, tenant_value_hash
    )
}

/// Build the metadata key holding the latest committed text manifest for a physical index.
pub(crate) fn make_text_index_manifest_key(index_name: &str) -> Bytes {
    super::key_metadata::manifest_key(DataScope::LegacyUnscoped, index_name)
}

/// Build the SSI guard key for a physical text index partition.
pub(crate) fn make_text_index_txn_guard_key(index_name: &str) -> Bytes {
    super::key_metadata::transaction_guard_key(DataScope::LegacyUnscoped, index_name)
}

/// Build the metadata key storing the live-state row for one indexed entity.
pub(crate) fn make_text_index_live_state_key(index_name: &str, entity_id: u64) -> Bytes {
    super::key_metadata::live_state_key(DataScope::LegacyUnscoped, index_name, entity_id)
}

/// Build the metadata key holding the latest logical version counter for a physical text index.
pub(crate) fn make_text_index_version_counter_key(index_name: &str) -> Bytes {
    super::key_metadata::version_counter_key(DataScope::LegacyUnscoped, index_name)
}

/// Stages one node's retired hash-keyed label row, the `$label` equality row
/// of a store before label identity, for fixtures of such stores.
pub(crate) fn add_to_legacy_node_label_index_scoped(
    txn: &DbTransaction,
    label: &str,
    node_id: NodeId,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    let key = super::hash_label_key(tenant_scope, super::HashLabelRow::Node(label));
    super::stage_shared_bitmap_membership(txn, &key, node_id, true)
}

/// Encode a RoaringTreemap to bytes
pub(crate) fn encode_roaring_treemap(bitmap: &RoaringTreemap) -> Bytes {
    SecondaryEqualityValue::encode_ids(bitmap)
}

/// Add a node to an equality index
pub(crate) fn add_to_equality_index(
    txn: &DbTransaction,
    property: &str,
    value: &str,
    node_id: NodeId,
) -> Result<(), HelixDbError> {
    super::add_to_equality_index_scoped(txn, property, value, node_id, DataScope::LegacyUnscoped)
}

/// Remove a node from an equality index
pub(crate) fn remove_from_equality_index(
    txn: &DbTransaction,
    property: &str,
    value: &str,
    node_id: NodeId,
) -> Result<(), HelixDbError> {
    super::remove_from_equality_index_scoped(
        txn,
        property,
        value,
        node_id,
        DataScope::LegacyUnscoped,
    )
}

/// Look up nodes by equality index
pub(crate) async fn lookup_equality_index(
    txn: &(impl DbReadOps + Send + Sync),
    property: &str,
    value: &str,
) -> Result<Vec<NodeId>, HelixDbError> {
    lookup_equality_index_scoped(txn, property, value, DataScope::LegacyUnscoped).await
}

/// Nodes in the `property` = `value` equality row; `$label` reads the node
/// label index, as [`lookup_node_label_index_scoped`] does.
pub(crate) async fn lookup_equality_index_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    property: &str,
    value: &str,
    tenant_scope: DataScope,
) -> Result<Vec<NodeId>, HelixDbError> {
    Ok(
        lookup_equality_index_set_scoped(txn, property, value, tenant_scope)
            .await?
            .iter()
            .collect(),
    )
}

/// Nodes in the `property` = `value` equality row; `$label` reads the node
/// label index, as [`lookup_node_label_index_scoped`] does.
pub(crate) async fn lookup_equality_index_set_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    property: &str,
    value: &str,
    tenant_scope: DataScope,
) -> Result<RoaringTreemap, HelixDbError> {
    if property == super::NODE_LABEL_PROPERTY {
        return lookup_node_label_index_scoped(txn, value, tenant_scope).await;
    }
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::Equality(EqualityIndexKey::new(
            hash_property_name(property),
            hash_property_value(value),
        ))),
    }
    .to_bytes();
    bitmap::Bitmap::read(txn, &key, None)
        .await
        .map(bitmap::Bitmap::into_unbudgeted)
}

/// At most `limit` nodes, restricted to `filter` when given, from the equality
/// rows of `property` in `tenant_scope`; `$label` scans the node label index.
pub(crate) async fn scan_equality_index_property_prefix_limited_filtered_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    property: &str,
    limit: usize,
    filter: Option<&RoaringTreemap>,
    tenant_scope: DataScope,
) -> Result<RoaringTreemap, HelixDbError> {
    if limit == 0 {
        return Ok(RoaringTreemap::new());
    }

    let prefix = super::equality_property_prefix(property);
    let mut iter = txn
        .scan_prefix(DataKey::data_prefix(tenant_scope, prefix), ..)
        .await?;
    let mut results = RoaringTreemap::new();

    while let Some(kv) = iter.next().await? {
        let mut indexed = super::decode_roaring_treemap(&kv.value)?;
        if let Some(filter) = filter {
            indexed &= filter;
        }
        for node_id in indexed.iter() {
            results.insert(node_id);
            if results.len() as usize >= limit {
                return Ok(results);
            }
        }
    }

    Ok(results)
}

/// Add a node to a range index
pub(crate) async fn add_to_range_index(
    txn: &DbTransaction,
    property: &str,
    value: &str,
    node_id: NodeId,
) -> Result<(), HelixDbError> {
    add_to_range_index_with_direction(txn, property, value, node_id, RangeIndexDirection::Asc).await
}

/// Add a node to a range index with explicit direction
pub(crate) async fn add_to_range_index_with_direction(
    txn: &DbTransaction,
    property: &str,
    value: &str,
    node_id: NodeId,
    direction: RangeIndexDirection,
) -> Result<(), HelixDbError> {
    add_to_range_index_with_direction_scoped(
        txn,
        property,
        value,
        node_id,
        direction,
        DataScope::LegacyUnscoped,
    )
    .await
}

pub(crate) async fn add_to_range_index_with_direction_scoped(
    txn: &DbTransaction,
    property: &str,
    value: &str,
    node_id: NodeId,
    direction: RangeIndexDirection,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::Range(RangeIndexKey::new(
            direction,
            hash_property_name(property),
            Cow::Borrowed(value),
            node_id,
        ))),
    }
    .to_bytes();
    Mutation::put(txn, &key, Bytes::new())?; // Empty value - presence is membership
    Ok(())
}

/// Scan a range index for all values
pub(crate) async fn scan_range_index(
    txn: &(impl DbReadOps + Send + Sync),
    direction: RangeIndexDirection,
    property: &str,
) -> Result<Vec<NodeId>, HelixDbError> {
    scan_range_index_scoped(txn, direction, property, DataScope::LegacyUnscoped).await
}

pub(crate) async fn scan_range_index_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    direction: RangeIndexDirection,
    property: &str,
    tenant_scope: DataScope,
) -> Result<Vec<NodeId>, HelixDbError> {
    let property_hash = hash_property_name(property);
    let prefix = RangeScanPrefix {
        direction,
        property_hash,
    }
    .to_bytes();
    let mut iter = txn
        .scan_prefix(DataKey::data_prefix(tenant_scope, prefix), ..)
        .await?;

    let mut results = Vec::new();
    while let Some(kv) = iter.next().await? {
        let Some(key) = tenant_scope.strip_key(&kv.key) else {
            continue;
        };
        let Ok(parsed) = RangeIndexKey::parse_from_slice(key) else {
            continue;
        };
        if parsed.direction() == direction && parsed.property_hash() == &property_hash {
            results.push(parsed.node_id());
        }
    }

    Ok(results)
}

pub(crate) fn edge_range_key_with_direction<'a>(
    edge_direction: EdgeRangeDirection,
    node: NodeId,
    property: &str,
    value: &'a str,
    edge_id: EdgeId,
    direction: RangeIndexDirection,
) -> DataKeyKind<'a> {
    DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeRange(EdgeRangeIndexKey::new(
        edge_direction,
        super::edge_range_index_direction(direction),
        node,
        hash_property_name(property),
        Cow::Borrowed(value),
        edge_id,
    )))
}

/// Add an edge to the edge label index
///
/// Updates both the outgoing index (source -> targets with label)
/// and the incoming index (target -> sources with label).
pub(crate) fn add_to_edge_label_index(
    txn: &DbTransaction,
    from: NodeId,
    to: NodeId,
    label: &str,
) -> Result<(), HelixDbError> {
    super::add_to_edge_label_index_scoped(txn, from, to, label, DataScope::LegacyUnscoped)
}

/// Remove an edge from the edge label index
pub(crate) fn remove_from_edge_label_index_scoped(
    txn: &DbTransaction,
    from: NodeId,
    to: NodeId,
    label: &str,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    // A label too long for any key was never admitted, so no row holds it.
    let Ok(identity) = label::LabelIdentity::new(label) else {
        return Ok(());
    };

    // Update outgoing index
    let out_key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabelNeighbor(
            label::EdgeLabelNeighborKey::new(EdgeRangeDirection::Out, from, identity),
        )),
    }
    .to_bytes();
    super::stage_shared_bitmap_membership(txn, &out_key, to, false)?;

    // Update incoming index
    let in_key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabelNeighbor(
            label::EdgeLabelNeighborKey::new(EdgeRangeDirection::In, to, identity),
        )),
    }
    .to_bytes();
    super::stage_shared_bitmap_membership(txn, &in_key, from, false)
}

/// Look up outgoing neighbors by edge label
///
/// Returns all target NodeIds reachable from `source` via edges with the given label.
pub(crate) async fn lookup_out_neighbors_by_label(
    txn: &(impl DbReadOps + Send + Sync),
    source: NodeId,
    label: &str,
) -> Result<RoaringTreemap, HelixDbError> {
    lookup_out_neighbors_by_label_scoped(txn, source, label, DataScope::LegacyUnscoped).await
}

pub(crate) async fn lookup_out_neighbors_by_label_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    source: NodeId,
    label: &str,
    tenant_scope: DataScope,
) -> Result<RoaringTreemap, HelixDbError> {
    super::read_neighbors_by_label(
        txn,
        LabelRowLayout::Exact,
        EdgeRangeDirection::Out,
        source,
        label,
        tenant_scope,
        None,
    )
    .await
    .map(bitmap::Bitmap::into_unbudgeted)
}

/// Look up incoming neighbors by edge label
///
/// Returns all source NodeIds that have edges to `target` with the given label.
pub(crate) async fn lookup_in_neighbors_by_label(
    txn: &(impl DbReadOps + Send + Sync),
    target: NodeId,
    label: &str,
) -> Result<RoaringTreemap, HelixDbError> {
    lookup_in_neighbors_by_label_scoped(txn, target, label, DataScope::LegacyUnscoped).await
}

pub(crate) async fn lookup_in_neighbors_by_label_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    target: NodeId,
    label: &str,
    tenant_scope: DataScope,
) -> Result<RoaringTreemap, HelixDbError> {
    super::read_neighbors_by_label(
        txn,
        LabelRowLayout::Exact,
        EdgeRangeDirection::In,
        target,
        label,
        tenant_scope,
        None,
    )
    .await
    .map(bitmap::Bitmap::into_unbudgeted)
}

/// Add an edge to the equality index (both directions)
pub(crate) fn add_to_edge_equality_index(
    txn: &DbTransaction,
    from: NodeId,
    to: NodeId,
    edge_id: EdgeId,
    property: &str,
    value: &str,
) -> Result<(), HelixDbError> {
    add_to_edge_equality_index_scoped(
        txn,
        from,
        to,
        edge_id,
        property,
        value,
        DataScope::LegacyUnscoped,
    )
}

pub(crate) fn add_to_edge_equality_index_scoped(
    txn: &DbTransaction,
    from: NodeId,
    to: NodeId,
    edge_id: EdgeId,
    property: &str,
    value: &str,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    let out_key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeEquality(
            EdgeEqualityIndexKey::new(
                EdgeEqualityDirection::Out,
                from,
                hash_property_name(property),
                hash_property_value(value),
            ),
        )),
    }
    .to_bytes();
    super::stage_shared_bitmap_membership(txn, &out_key, edge_id, true)?;

    let in_key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeEquality(
            EdgeEqualityIndexKey::new(
                EdgeEqualityDirection::In,
                to,
                hash_property_name(property),
                hash_property_value(value),
            ),
        )),
    }
    .to_bytes();
    super::stage_shared_bitmap_membership(txn, &in_key, edge_id, true)?;

    let global_key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::GlobalEdgeEquality(
            crate::encoding::indexes::equality::GlobalEdgeEqualityIndexKey::new(
                hash_property_name(property),
                hash_property_value(value),
            ),
        )),
    }
    .to_bytes();
    super::stage_shared_bitmap_membership(txn, &global_key, edge_id, true)
}

/// Look up edges by equality (outgoing from source)
pub(crate) async fn lookup_edges_out_by_equality(
    txn: &(impl DbReadOps + Send + Sync),
    source: NodeId,
    property: &str,
    value: &str,
) -> Result<RoaringTreemap, HelixDbError> {
    lookup_edges_out_by_equality_scoped(txn, source, property, value, DataScope::LegacyUnscoped)
        .await
}

pub(crate) async fn lookup_edges_out_by_equality_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    source: NodeId,
    property: &str,
    value: &str,
    tenant_scope: DataScope,
) -> Result<RoaringTreemap, HelixDbError> {
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeEquality(
            EdgeEqualityIndexKey::new(
                EdgeEqualityDirection::Out,
                source,
                hash_property_name(property),
                hash_property_value(value),
            ),
        )),
    }
    .to_bytes();
    match txn.get(&key).await? {
        Some(data) => super::decode_roaring_treemap(&data),
        None => Ok(RoaringTreemap::new()),
    }
}

pub(crate) async fn lookup_edges_in_by_equality_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    target: NodeId,
    property: &str,
    value: &str,
    tenant_scope: DataScope,
) -> Result<RoaringTreemap, HelixDbError> {
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeEquality(
            EdgeEqualityIndexKey::new(
                EdgeEqualityDirection::In,
                target,
                hash_property_name(property),
                hash_property_value(value),
            ),
        )),
    }
    .to_bytes();
    match txn.get(&key).await? {
        Some(data) => super::decode_roaring_treemap(&data),
        None => Ok(RoaringTreemap::new()),
    }
}

/// Add an edge to the global label -> edge IDs index.
pub(crate) fn add_to_global_edge_label_index(
    txn: &DbTransaction,
    label: &str,
    edge_id: EdgeId,
) -> Result<(), HelixDbError> {
    super::add_to_global_edge_label_index_scoped(txn, label, edge_id, DataScope::LegacyUnscoped)
}

/// Remove an edge from the global label -> edge IDs index.
pub(crate) fn remove_from_global_edge_label_index(
    txn: &DbTransaction,
    label: &str,
    edge_id: EdgeId,
) -> Result<(), HelixDbError> {
    super::remove_from_global_edge_label_index_scoped(
        txn,
        label,
        edge_id,
        DataScope::LegacyUnscoped,
    )
}

/// Look up all edge IDs for a label from the global edge-label index.
pub(crate) async fn lookup_global_edge_label_index(
    txn: &(impl DbReadOps + Send + Sync),
    label: &str,
) -> Result<RoaringTreemap, HelixDbError> {
    lookup_global_edge_label_index_scoped(txn, label, DataScope::LegacyUnscoped).await
}

pub(crate) async fn lookup_global_edge_label_index_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    label: &str,
    tenant_scope: DataScope,
) -> Result<RoaringTreemap, HelixDbError> {
    super::read_global_edge_label(txn, LabelRowLayout::Exact, label, tenant_scope, None)
        .await
        .map(bitmap::Bitmap::into_unbudgeted)
}

/// Look up all node IDs carrying `label` from the node label index.
pub(crate) async fn lookup_node_label_index_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    label: &str,
    tenant_scope: DataScope,
) -> Result<RoaringTreemap, HelixDbError> {
    super::read_node_label(txn, LabelRowLayout::Exact, label, tenant_scope, None)
        .await
        .map(bitmap::Bitmap::into_unbudgeted)
}

/// Look up all edge IDs for a globally indexed edge property/value pair.
pub(crate) async fn lookup_global_edge_equality_index(
    txn: &(impl DbReadOps + Send + Sync),
    property: &str,
    value: &str,
) -> Result<RoaringTreemap, HelixDbError> {
    lookup_global_edge_equality_index_scoped(txn, property, value, DataScope::LegacyUnscoped).await
}

pub(crate) async fn lookup_global_edge_equality_index_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    property: &str,
    value: &str,
    tenant_scope: DataScope,
) -> Result<RoaringTreemap, HelixDbError> {
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::GlobalEdgeEquality(
            crate::encoding::indexes::equality::GlobalEdgeEqualityIndexKey::new(
                hash_property_name(property),
                hash_property_value(value),
            ),
        )),
    }
    .to_bytes();
    match txn.get(&key).await? {
        Some(data) => super::decode_roaring_treemap(&data),
        None => Ok(RoaringTreemap::new()),
    }
}

/// Look up edge IDs by exact `(from, to)` endpoints.
pub(crate) async fn lookup_edge_pair_index(
    txn: &(impl DbReadOps + Send + Sync),
    from: NodeId,
    to: NodeId,
) -> Result<RoaringTreemap, HelixDbError> {
    lookup_edge_pair_index_scoped(txn, from, to, DataScope::LegacyUnscoped).await
}

pub(crate) async fn lookup_edge_pair_index_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    from: NodeId,
    to: NodeId,
    tenant_scope: DataScope,
) -> Result<RoaringTreemap, HelixDbError> {
    super::lookup_edge_pair_index_admitted(txn, from, to, tenant_scope, None)
        .await
        .map(bitmap::Bitmap::into_unbudgeted)
}

/// Add an edge to the range index with explicit direction (both directions)
pub(crate) async fn add_to_edge_range_index_with_direction(
    txn: &DbTransaction,
    from: NodeId,
    to: NodeId,
    edge_id: EdgeId,
    property: &str,
    value: &str,
    direction: RangeIndexDirection,
) -> Result<(), HelixDbError> {
    add_to_edge_range_index_with_direction_scoped(
        txn,
        from,
        to,
        edge_id,
        property,
        value,
        direction,
        DataScope::LegacyUnscoped,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn add_to_edge_range_index_with_direction_scoped(
    txn: &DbTransaction,
    from: NodeId,
    to: NodeId,
    edge_id: EdgeId,
    property: &str,
    value: &str,
    direction: RangeIndexDirection,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    let out_key = edge_range_key_with_direction(
        EdgeRangeDirection::Out,
        from,
        property,
        value,
        edge_id,
        direction,
    );
    let out_key = DataKey::Data {
        scope: tenant_scope,
        kind: out_key,
    }
    .to_bytes();
    Mutation::put(txn, &out_key, Bytes::new())?;

    let in_key = edge_range_key_with_direction(
        EdgeRangeDirection::In,
        to,
        property,
        value,
        edge_id,
        direction,
    );
    let in_key = DataKey::Data {
        scope: tenant_scope,
        kind: in_key,
    }
    .to_bytes();
    Mutation::put(txn, &in_key, Bytes::new())?;

    let global_key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::GlobalEdgeRange(
            GlobalEdgeRangeIndexKey::new(
                direction,
                hash_property_name(property),
                Cow::Borrowed(value),
                edge_id,
            ),
        )),
    }
    .to_bytes();
    Mutation::put(txn, &global_key, Bytes::new())?;

    Ok(())
}

/// Look up the edges at one endpoint with any range-indexed value of
/// `property` in the requested direction.
pub(crate) async fn scan_edge_range_index_prefix_with_direction(
    txn: &(impl DbReadOps + Send + Sync),
    endpoint: EdgeRangeDirection,
    node: NodeId,
    property: &str,
    direction: RangeIndexDirection,
) -> Result<Vec<EdgeId>, HelixDbError> {
    let property_hash = hash_property_name(property);
    let prefix = EdgeRangeScanPrefix {
        edge_direction: endpoint,
        range_direction: super::edge_range_index_direction(direction),
    }
    .to_bytes();
    let mut iter = txn.scan_prefix(prefix, ..).await?;
    let mut results = Vec::new();

    while let Some(kv) = iter.next().await? {
        let Ok(parsed) = EdgeRangeIndexKey::parse_from_slice(&kv.key) else {
            continue;
        };
        if parsed.source() == node && parsed.property_hash() == &property_hash {
            results.push(parsed.edge_id());
        }
    }

    Ok(results)
}

/// Scan all globally indexed edge range rows for a property.
pub(crate) async fn scan_global_edge_range_index_all_with_direction_limited(
    txn: &(impl DbReadOps + Send + Sync),
    property: &str,
    direction: RangeIndexDirection,
    limit: Option<usize>,
) -> Result<Vec<EdgeId>, HelixDbError> {
    scan_global_edge_range_index_all_with_direction_limited_scoped(
        txn,
        property,
        direction,
        limit,
        DataScope::LegacyUnscoped,
    )
    .await
}

pub(crate) async fn scan_global_edge_range_index_all_with_direction_limited_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    property: &str,
    direction: RangeIndexDirection,
    limit: Option<usize>,
    tenant_scope: DataScope,
) -> Result<Vec<EdgeId>, HelixDbError> {
    let property_hash = hash_property_name(property);
    let prefix = GlobalEdgeRangeScanPrefix {
        direction,
        property_hash,
    }
    .to_bytes();
    let mut iter = txn
        .scan_prefix(DataKey::data_prefix(tenant_scope, prefix), ..)
        .await?;
    let mut results = Vec::new();

    while let Some(kv) = iter.next().await? {
        let Some(key) = tenant_scope.strip_key(&kv.key) else {
            continue;
        };
        let Ok(parsed) = GlobalEdgeRangeIndexKey::parse_from_slice(key) else {
            continue;
        };
        if parsed.direction() == direction && parsed.property_hash() == &property_hash {
            results.push(parsed.edge_id());
            if limit.is_some_and(|limit| results.len() >= limit) {
                break;
            }
        }
    }

    Ok(results)
}

/// Get edge endpoints
pub(crate) async fn get_edge_endpoints(
    txn: &(impl DbReadOps + Send + Sync),
    edge_id: EdgeId,
) -> Result<Option<(NodeId, NodeId)>, HelixDbError> {
    super::get_edge_endpoints_scoped(txn, edge_id, DataScope::LegacyUnscoped).await
}

/// Get edge properties by edge ID
pub(crate) async fn get_edge_properties_by_id(
    txn: &(impl DbReadOps + Send + Sync),
    edge_id: EdgeId,
) -> Result<Vec<Property>, HelixDbError> {
    get_edge_properties_by_id_scoped(txn, edge_id, DataScope::LegacyUnscoped).await
}

pub(crate) async fn get_edge_properties_by_id_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    edge_id: EdgeId,
    tenant_scope: DataScope,
) -> Result<Vec<Property>, HelixDbError> {
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::EdgePropertyById(EdgePropertyByIdKey::new(edge_id)),
    }
    .to_bytes();
    match txn.get(&key).await? {
        Some(data) => Ok(decode_properties(&data)?),
        None => Ok(Vec::new()),
    }
}
