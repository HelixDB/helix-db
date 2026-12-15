//! Graph index rows and search engines.
//!
//! - [`vector`]: ANN (Approximate Nearest Neighbor) search on vector properties
//! - [`text`]: BM25 full-text search on string properties
//! - this module: readers of the label, edge-pair and edge-endpoint rows, the
//!   persisted vector and text index names, and the writers and bulk deletes
//!   that only migrations of older stores call
//!
//! Secondary equality and range indexes are not served from here:
//! `crate::index_lifecycle::secondary` owns their generations and the
//! interpreter reads them through it. What this module keeps of the legacy v1
//! secondary rows is their retirement.
//!
//! Persistence is defined by [`crate::encoding::v2::keys`] and
//! [`crate::encoding::v2::values`], including tenant scopes and index generations.
//! Use those typed codecs rather than constructing keys from layout sketches.
//! [`crate::index_lifecycle`] owns catalog and generation validity.

pub(crate) mod substring;
#[cfg(test)]
mod test_support;
pub mod text;
pub mod vector;

#[cfg(test)]
pub(crate) use test_support::*;

use bytes::Bytes;
use roaring::RoaringTreemap;
use slatedb::DbTransaction;

use crate::config::{TextElementType, VectorElementType};
#[cfg(any(
    test,
    feature = "index-lifecycle-testing",
    feature = "production-scale"
))]
use crate::encoding::indexes::equality::EqualityIndexKey;
use crate::encoding::indexes::equality::{
    scans::{EdgeEqualityScanPrefix, EqualityScanPrefix, GlobalEdgeEqualityScanPrefix},
    EdgeEqualityIndexKey,
};
#[cfg(any(
    test,
    feature = "index-lifecycle-testing",
    feature = "production-scale"
))]
use crate::encoding::indexes::hash_property_value;
use crate::encoding::indexes::label;
use crate::encoding::indexes::range::{
    scans::{EdgeRangeScanPrefix, GlobalEdgeRangeScanPrefix, RangeScanPrefix},
    EdgeRangeIndexDirection, EdgeRangeIndexKey, RangeIndexDirection,
};
use crate::encoding::indexes::{hash_property_name, EdgeDirection as EdgeRangeDirection};
use crate::encoding::keys::scope::DataScope;
use crate::encoding::keys::{EdgeEndpointsKey, EdgePropertyByIdKey};
use crate::encoding::property::encode_properties;
use crate::encoding::property::property::Property;
use crate::encoding::property::property_value::PropertyValue;
use crate::encoding::v2::keys::indexes::PropertyIndexKey;
use crate::encoding::v2::keys::{DataKey, DataKeyKind};
use crate::encoding::v2::legacy::label_hash;
use crate::encoding::v2::legacy::text::storage_keys::{
    self as key_metadata, LegacyTextMetadataElement as TextMetadataElement,
};
use crate::encoding::v2::values::edge_endpoints::EdgeEndpointsValue;
use crate::encoding::v2::values::indexes::{BitmapMembershipDelta, SecondaryEqualityValue};
use crate::encoding::{EdgeId, NodeId};
use crate::error::HelixDbError;
use crate::index_lifecycle::repository::{LabelRowLayout, LayoutView};
use crate::query_resources::{self, bitmap};
use crate::transaction::Mutation;
use slatedb::DbReadOps;

/// Build a deterministic vector index name from element type, label, and property.
///
/// This keeps index names compact by hashing label and property values.
pub fn vector_index_name(element_type: VectorElementType, label: &str, property: &str) -> String {
    let label_hash = hash_index_component(label);
    let prop_hash = hash_index_component(property);
    let prefix = match element_type {
        VectorElementType::Node => 'n',
        VectorElementType::Edge => 'e',
    };
    format!("vec:{}:{:016x}:{:016x}", prefix, label_hash, prop_hash)
}

/// Build a deterministic text index name from element type, label, and property.
pub fn text_index_name(element_type: TextElementType, label: &str, property: &str) -> String {
    let label_hash = hash_index_component(label);
    let prop_hash = hash_index_component(property);
    let prefix = match element_type {
        TextElementType::Node => 'n',
        TextElementType::Edge => 'e',
    };
    format!("fts:{}:{:016x}:{:016x}", prefix, label_hash, prop_hash)
}

/// Build a deterministic multitenant vector index name.
pub fn vector_tenant_index_name(
    element_type: VectorElementType,
    label: &str,
    property: &str,
    tenant_property: &str,
    tenant_value: &PropertyValue,
) -> String {
    let label_hash = hash_index_component(label);
    let prop_hash = hash_index_component(property);
    let tenant_prop_hash = hash_index_component(tenant_property);
    let tenant_value_hash = hash_property_value_component(tenant_value);
    let prefix = match element_type {
        VectorElementType::Node => 'n',
        VectorElementType::Edge => 'e',
    };
    format!(
        "vecmt:{}:{:016x}:{:016x}:{:016x}:{:016x}",
        prefix, label_hash, prop_hash, tenant_prop_hash, tenant_value_hash
    )
}

/// Build the deterministic prefix shared by all tenant partitions for a vector definition.
pub fn vector_tenant_index_name_prefix(
    element_type: VectorElementType,
    label: &str,
    property: &str,
    tenant_property: &str,
) -> String {
    let label_hash = hash_index_component(label);
    let prop_hash = hash_index_component(property);
    let tenant_prop_hash = hash_index_component(tenant_property);
    let prefix = match element_type {
        VectorElementType::Node => 'n',
        VectorElementType::Edge => 'e',
    };
    format!(
        "vecmt:{}:{:016x}:{:016x}:{:016x}:",
        prefix, label_hash, prop_hash, tenant_prop_hash
    )
}

/// Prefix of every retired JSON text manifest row in `scope`, for backups
/// that still copy the blobs those rows name.
pub(crate) fn make_text_index_manifest_scan_prefix_scoped(scope: DataScope) -> Bytes {
    key_metadata::manifest_scan_prefix(scope)
}

pub fn make_text_index_manifest_prefix_scoped(
    scope: DataScope,
    element_type: TextElementType,
    label: &str,
    property: &str,
    tenant_scoped: bool,
) -> Bytes {
    let label_hash = hash_index_component(label);
    let prop_hash = hash_index_component(property);
    key_metadata::manifest_prefix(
        scope,
        text_metadata_element(element_type),
        label_hash,
        prop_hash,
        tenant_scoped,
    )
}

const fn text_metadata_element(element_type: TextElementType) -> TextMetadataElement {
    match element_type {
        TextElementType::Node => TextMetadataElement::Node,
        TextElementType::Edge => TextMetadataElement::Edge,
    }
}

pub(crate) fn hash_index_component(value: &str) -> u64 {
    use std::hash::{Hash, Hasher};
    // Persisted index names are a storage-format contract. `DefaultHasher`
    // currently delegates to SipHash-1-3 with zero keys, but the standard
    // library does not promise that implementation forever. Pin the algorithm
    // and keys explicitly so compiler upgrades cannot silently rename indexes.
    let mut hasher = siphasher::sip::SipHasher13::new_with_keys(0, 0);
    value.hash(&mut hasher);
    hasher.finish()
}

pub(crate) fn hash_property_value_component(value: &PropertyValue) -> u64 {
    use std::hash::{Hash, Hasher};

    // This value is embedded in persisted tenant-scoped text/vector index
    // names. Keep it byte-for-byte compatible with the legacy DefaultHasher
    // output while making the algorithm an explicit storage-format contract.
    let mut hasher = siphasher::sip::SipHasher13::new_with_keys(0, 0);
    match value {
        PropertyValue::Null => {
            0u8.hash(&mut hasher);
        }
        PropertyValue::Bool(v) => {
            1u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::I64(v) => {
            2u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::DateTime(v) => {
            11u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::F64(v) => {
            3u8.hash(&mut hasher);
            v.to_bits().hash(&mut hasher);
        }
        PropertyValue::F32(v) => {
            4u8.hash(&mut hasher);
            v.to_bits().hash(&mut hasher);
        }
        PropertyValue::String(v) => {
            5u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::Bytes(v) => {
            6u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::I64Array(v) => {
            7u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::F64Array(v) => {
            8u8.hash(&mut hasher);
            for item in v {
                item.to_bits().hash(&mut hasher);
            }
        }
        PropertyValue::F32Array(v) => {
            9u8.hash(&mut hasher);
            for item in v {
                item.to_bits().hash(&mut hasher);
            }
        }
        PropertyValue::StringArray(v) => {
            10u8.hash(&mut hasher);
            v.hash(&mut hasher);
        }
        PropertyValue::Array(v) => {
            12u8.hash(&mut hasher);
            for item in v {
                hash_property_value_component(item).hash(&mut hasher);
            }
        }
        // Exactly the generic array of the same datetimes, the form such a
        // list had before it had its own variant, so its index names stay.
        PropertyValue::DateTimeArray(v) => {
            12u8.hash(&mut hasher);
            for item in v {
                hash_property_value_component(&PropertyValue::DateTime(*item)).hash(&mut hasher);
            }
        }
        PropertyValue::Object(v) => {
            13u8.hash(&mut hasher);
            for (key, item) in v {
                key.hash(&mut hasher);
                hash_property_value_component(item).hash(&mut hasher);
            }
        }
    }
    hasher.finish()
}

/// Decode a RoaringTreemap from bytes
pub fn decode_roaring_treemap(data: &[u8]) -> Result<RoaringTreemap, HelixDbError> {
    Ok(SecondaryEqualityValue::decode(data)?.into_ids())
}

fn stage_shared_bitmap_membership(
    txn: &DbTransaction,
    key: &Bytes,
    entity_id: u64,
    present: bool,
) -> Result<(), HelixDbError> {
    let mut delta = BitmapMembershipDelta::default();
    if present {
        delta.add(entity_id);
    } else {
        delta.remove(entity_id);
    }
    let mut merges = crate::transaction::Mutation::merge_batch(txn, 1)?;
    merges.bitmap(crate::transaction::merges::Key::Encoded(key), &delta)?;
    merges.stage()
}

/// Adds `node_id` to the `property` = `value` equality row. `$label` is
/// served by the node label index, so it stages `value`'s label row instead.
#[cfg(any(
    test,
    feature = "index-lifecycle-testing",
    feature = "production-scale"
))]
pub(crate) fn add_to_equality_index_scoped(
    txn: &DbTransaction,
    property: &str,
    value: &str,
    node_id: NodeId,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    if property == NODE_LABEL_PROPERTY {
        let key = node_label_key(tenant_scope, label::LabelIdentity::new(value)?);
        return stage_shared_bitmap_membership(txn, &key, node_id, true);
    }
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::Equality(EqualityIndexKey::new(
            hash_property_name(property),
            hash_property_value(value),
        ))),
    }
    .to_bytes();

    stage_shared_bitmap_membership(txn, &key, node_id, true)
}

/// Removes `node_id` from the `property` = `value` equality row; `$label`
/// is the node label index, as for [`add_to_equality_index_scoped`].
#[cfg(any(
    test,
    feature = "index-lifecycle-testing",
    feature = "production-scale"
))]
pub(crate) fn remove_from_equality_index_scoped(
    txn: &DbTransaction,
    property: &str,
    value: &str,
    node_id: NodeId,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    if property == NODE_LABEL_PROPERTY {
        // A label too long for any key was never admitted, so no row holds it.
        let Ok(identity) = label::LabelIdentity::new(value) else {
            return Ok(());
        };
        return stage_shared_bitmap_membership(
            txn,
            &node_label_key(tenant_scope, identity),
            node_id,
            false,
        );
    }
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::Equality(EqualityIndexKey::new(
            hash_property_name(property),
            hash_property_value(value),
        ))),
    }
    .to_bytes();

    stage_shared_bitmap_membership(txn, &key, node_id, false)
}

fn edge_range_index_direction(direction: RangeIndexDirection) -> EdgeRangeIndexDirection {
    match direction {
        RangeIndexDirection::Asc => EdgeRangeIndexDirection::Asc,
        RangeIndexDirection::Desc => EdgeRangeIndexDirection::Desc,
    }
}

/// Delete all node equality index rows for a property; `$label` deletes the
/// node label index.
pub async fn delete_equality_index_entries_for_property(
    txn: &DbTransaction,
    property: &str,
) -> Result<(), HelixDbError> {
    let prefix = equality_property_prefix(property);

    let mut iter = txn.scan_prefix(prefix, ..).await?;
    while let Some(kv) = iter.next().await? {
        txn.delete(&kv.key)?;
    }

    Ok(())
}

/// Delete all node range index rows for a property in the direction.
pub async fn delete_range_index_entries_for_property_with_direction(
    txn: &DbTransaction,
    property: &str,
    direction: RangeIndexDirection,
) -> Result<(), HelixDbError> {
    let prefix = RangeScanPrefix {
        direction,
        property_hash: hash_property_name(property),
    }
    .to_bytes();

    let mut iter = txn.scan_prefix(prefix, ..).await?;
    while let Some(kv) = iter.next().await? {
        txn.delete(&kv.key)?;
    }

    Ok(())
}

/// Delete all directional edge equality index rows for a property.
pub async fn delete_edge_equality_index_entries_for_property(
    txn: &DbTransaction,
    property: &str,
) -> Result<(), HelixDbError> {
    let prop_hash = hash_property_name(property);
    let mut iter = txn
        .scan_prefix(EdgeEqualityScanPrefix.to_bytes(), ..)
        .await?;

    while let Some(kv) = iter.next().await? {
        let Ok(parsed) = EdgeEqualityIndexKey::parse_from_slice(&kv.key) else {
            continue;
        };
        if parsed.property_hash() == &prop_hash {
            txn.delete(&kv.key)?;
        }
    }

    Ok(())
}

/// Delete all global edge equality rows in one legacy property-hash lane.
///
/// Distinct legacy properties with the same 32-bit hash share this lane. V1
/// migration must therefore call this only after every current full-string
/// identity has converged to an Active generation.
pub(crate) async fn delete_global_edge_equality_index_entries_for_property(
    txn: &DbTransaction,
    property: &str,
) -> Result<(), HelixDbError> {
    let prefix = GlobalEdgeEqualityScanPrefix {
        property_hash: hash_property_name(property),
    }
    .to_bytes();
    let mut iter = txn.scan_prefix(prefix, ..).await?;
    while let Some(kv) = iter.next().await? {
        txn.delete(&kv.key)?;
    }
    Ok(())
}

/// Delete all directional edge range index rows for a property in the direction.
pub async fn delete_edge_range_index_entries_for_property_with_direction(
    txn: &DbTransaction,
    property: &str,
    direction: RangeIndexDirection,
) -> Result<(), HelixDbError> {
    let prop_hash = hash_property_name(property);
    let range_direction = edge_range_index_direction(direction);
    for edge_direction in [EdgeRangeDirection::Out, EdgeRangeDirection::In] {
        let prefix = EdgeRangeScanPrefix {
            edge_direction,
            range_direction,
        }
        .to_bytes();
        let mut iter = txn.scan_prefix(prefix, ..).await?;

        while let Some(kv) = iter.next().await? {
            let Ok(parsed) = EdgeRangeIndexKey::parse_from_slice(&kv.key) else {
                continue;
            };
            if parsed.property_hash() == &prop_hash {
                txn.delete(&kv.key)?;
            }
        }
    }

    Ok(())
}

/// Delete all global edge range rows in one legacy property-hash lane and
/// physical direction.
///
/// Distinct legacy properties with the same 32-bit hash share this lane. V1
/// migration must therefore call this only after every current full-string
/// identity has converged to an Active generation.
pub(crate) async fn delete_global_edge_range_index_entries_for_property_with_direction(
    txn: &DbTransaction,
    property: &str,
    direction: RangeIndexDirection,
) -> Result<(), HelixDbError> {
    let prefix = GlobalEdgeRangeScanPrefix {
        direction,
        property_hash: hash_property_name(property),
    }
    .to_bytes();
    let mut iter = txn.scan_prefix(prefix, ..).await?;
    while let Some(kv) = iter.next().await? {
        txn.delete(&kv.key)?;
    }
    Ok(())
}

// =============================================================================
// Edge Label Index Functions
// =============================================================================

pub fn add_to_edge_label_index_scoped(
    txn: &DbTransaction,
    from: NodeId,
    to: NodeId,
    label: &str,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    let identity = label::LabelIdentity::new(label)?;

    // Update outgoing index: from + label -> to
    let out_key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabelNeighbor(
            label::EdgeLabelNeighborKey::new(EdgeRangeDirection::Out, from, identity),
        )),
    }
    .to_bytes();
    stage_shared_bitmap_membership(txn, &out_key, to, true)?;

    // Update incoming index: to + label -> from
    let in_key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabelNeighbor(
            label::EdgeLabelNeighborKey::new(EdgeRangeDirection::In, to, identity),
        )),
    }
    .to_bytes();
    stage_shared_bitmap_membership(txn, &in_key, from, true)
}

/// Stages one edge's two retired hash-keyed neighbor rows.
///
/// Only the graph-format V1 rewrite stages hash-keyed label rows here, and
/// only on a store before label identity is published: it runs in the writer
/// open that starts the label identity copy, which then copies them.
pub(crate) fn add_to_legacy_edge_label_index_scoped(
    txn: &DbTransaction,
    from: NodeId,
    to: NodeId,
    label: &str,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    for (direction, node, neighbor) in [
        (EdgeRangeDirection::Out, from, to),
        (EdgeRangeDirection::In, to, from),
    ] {
        let key = hash_label_key(tenant_scope, HashLabelRow::Neighbor(direction, node, label));
        stage_shared_bitmap_membership(txn, &key, neighbor, true)?;
    }
    Ok(())
}

/// Opposite endpoints of `node`'s `label` edges in `direction`, read from
/// `view` in the layout of the snapshot it reads (see [`read_label_row`]).
pub(crate) async fn lookup_neighbors_by_label_admitted(
    view: &impl LayoutView,
    direction: EdgeRangeDirection,
    node: NodeId,
    label: &str,
    tenant_scope: DataScope,
    budget: Option<&query_resources::Budget>,
) -> Result<bitmap::Bitmap, HelixDbError> {
    read_neighbors_by_label(
        view.reads(),
        view.compatibility().label_rows(),
        direction,
        node,
        label,
        tenant_scope,
        budget,
    )
    .await
}

async fn read_neighbors_by_label(
    txn: &(impl DbReadOps + Send + Sync),
    layout: LabelRowLayout,
    direction: EdgeRangeDirection,
    node: NodeId,
    label: &str,
    tenant_scope: DataScope,
    budget: Option<&query_resources::Budget>,
) -> Result<bitmap::Bitmap, HelixDbError> {
    match neighbor_label_row_key(layout, direction, node, label, tenant_scope) {
        Some(key) => bitmap::Bitmap::read(txn, &key, budget).await,
        None => bitmap::Bitmap::empty(budget),
    }
}

/// The key of `node`'s row of neighbors across `label` edges in `direction`,
/// where a store of `layout` files it (see [`read_label_row`]), or `None`
/// when no such row exists: a label too long for any exact key.
pub(crate) fn neighbor_label_row_key(
    layout: LabelRowLayout,
    direction: EdgeRangeDirection,
    node: NodeId,
    label: &str,
    tenant_scope: DataScope,
) -> Option<Bytes> {
    match layout {
        LabelRowLayout::Hash => Some(DataKey::data_prefix(
            tenant_scope,
            label_hash::LegacyEdgeLabelNeighborKey::for_label(direction, node, label).to_bytes(),
        )),
        LabelRowLayout::Exact => label::LabelIdentity::new(label).ok().map(|identity| {
            DataKey::Data {
                scope: tenant_scope,
                kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabelNeighbor(
                    label::EdgeLabelNeighborKey::new(direction, node, identity),
                )),
            }
            .to_bytes()
        }),
    }
}

/// Reads one label row with one point read.
///
/// Until the writer publishes the label identity migration, readers use the
/// retired hash key (`legacy`): the exact rows may be missing or an incomplete
/// copy. Once it is published they use the exact key (`exact`). A label too
/// long for any exact key (`exact` returns `None`) has no exact row.
///
/// The test fixtures that read and write label rows use exact rows only, as
/// for a published store. Graph writes go through the interpreter, which
/// files label rows under both keys while the copy runs.
async fn read_label_row(
    txn: &(impl DbReadOps + Send + Sync),
    layout: LabelRowLayout,
    budget: Option<&query_resources::Budget>,
    exact: impl FnOnce() -> Option<Bytes>,
    legacy: impl FnOnce() -> Bytes,
) -> Result<bitmap::Bitmap, HelixDbError> {
    match layout {
        LabelRowLayout::Hash => bitmap::Bitmap::read(txn, &legacy(), budget).await,
        LabelRowLayout::Exact => match exact() {
            Some(key) => bitmap::Bitmap::read(txn, &key, budget).await,
            None => bitmap::Bitmap::empty(budget),
        },
    }
}

/// Property name the node label index serves in the equality helpers.
const NODE_LABEL_PROPERTY: &str = "$label";

/// The logical prefix of every node equality row of `property`: of every
/// node label row for `$label`, which the node label index serves.
fn equality_property_prefix(property: &str) -> Bytes {
    if property == NODE_LABEL_PROPERTY {
        return label::LabelScanPrefix::NodeLabels.to_bytes();
    }
    EqualityScanPrefix {
        property_hash: hash_property_name(property),
    }
    .to_bytes()
}

fn node_label_key(scope: DataScope, identity: label::LabelIdentity<'_>) -> Bytes {
    DataKey::Data {
        scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::NodeLabel(label::NodeLabelKey::new(
            identity,
        ))),
    }
    .to_bytes()
}

/// Stages one node's retired hash-keyed label row, the `$label` equality row
/// of a store before label identity, for fixtures of such stores.
#[cfg(test)]
pub(crate) fn add_to_legacy_node_label_index_scoped(
    txn: &DbTransaction,
    label: &str,
    node_id: NodeId,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    let key = hash_label_key(tenant_scope, HashLabelRow::Node(label));
    stage_shared_bitmap_membership(txn, &key, node_id, true)
}

/// Stages `entity_id` joining (`present`) or leaving one retired hash-keyed
/// label row, as a graph write on a store that still files hash rows does,
/// for fixtures that write graph rows directly.
#[cfg(any(
    test,
    feature = "index-lifecycle-testing",
    feature = "production-scale"
))]
pub(crate) fn stage_hash_label_membership(
    txn: &DbTransaction,
    row: HashLabelRow<'_>,
    entity_id: u64,
    present: bool,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    stage_shared_bitmap_membership(txn, &hash_label_key(tenant_scope, row), entity_id, present)
}

/// One label row a store before label identity files under its label's hash.
#[derive(Debug, Clone, Copy)]
pub(crate) enum HashLabelRow<'a> {
    /// The `$label` equality row of a node label.
    Node(&'a str),
    /// The global row of an edge label.
    Edge(&'a str),
    /// One endpoint's neighbors across edges of a label, in one direction.
    Neighbor(EdgeRangeDirection, NodeId, &'a str),
}

/// The retired hash key of `scope`'s `row`, which readers of a store whose
/// label identity copy has not published still read.
pub(crate) fn hash_label_key(scope: DataScope, row: HashLabelRow<'_>) -> Bytes {
    match row {
        HashLabelRow::Node(label) => DataKey::Data {
            scope,
            kind: DataKeyKind::PropertyIndex(PropertyIndexKey::Equality(
                label_hash::LegacyNodeLabelKey::for_label(label),
            )),
        }
        .to_bytes(),
        HashLabelRow::Edge(label) => DataKey::data_prefix(
            scope,
            label_hash::LegacyEdgeLabelKey::for_label(label).to_bytes(),
        ),
        HashLabelRow::Neighbor(direction, node, label) => DataKey::data_prefix(
            scope,
            label_hash::LegacyEdgeLabelNeighborKey::for_label(direction, node, label).to_bytes(),
        ),
    }
}

// =============================================================================
// Edge Property Index Functions (Equality and Range)
// =============================================================================

pub fn add_to_global_edge_label_index_scoped(
    txn: &DbTransaction,
    label: &str,
    edge_id: EdgeId,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabel(label::EdgeLabelKey::new(
            label::LabelIdentity::new(label)?,
        ))),
    }
    .to_bytes();
    stage_shared_bitmap_membership(txn, &key, edge_id, true)
}

/// Stages one edge's retired hash-keyed global label row; see
/// [`add_to_legacy_edge_label_index_scoped`] for who stages these.
pub(crate) fn add_to_legacy_global_edge_label_index_scoped(
    txn: &DbTransaction,
    label: &str,
    edge_id: EdgeId,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    let key = hash_label_key(tenant_scope, HashLabelRow::Edge(label));
    stage_shared_bitmap_membership(txn, &key, edge_id, true)
}

#[cfg(any(
    test,
    feature = "index-lifecycle-testing",
    feature = "production-scale"
))]
pub(crate) fn remove_from_global_edge_label_index_scoped(
    txn: &DbTransaction,
    label: &str,
    edge_id: EdgeId,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    // A label too long for any key was never admitted, so no row holds it.
    let Ok(identity) = label::LabelIdentity::new(label) else {
        return Ok(());
    };
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabel(label::EdgeLabelKey::new(
            identity,
        ))),
    }
    .to_bytes();
    stage_shared_bitmap_membership(txn, &key, edge_id, false)
}

/// Every edge of `label`; see [`lookup_neighbors_by_label_admitted`] for
/// `view`.
pub(crate) async fn lookup_global_edge_label_index_admitted(
    view: &impl LayoutView,
    label: &str,
    tenant_scope: DataScope,
    budget: Option<&query_resources::Budget>,
) -> Result<bitmap::Bitmap, HelixDbError> {
    read_global_edge_label(
        view.reads(),
        view.compatibility().label_rows(),
        label,
        tenant_scope,
        budget,
    )
    .await
}

/// Every edge of `label`, read in `layout`, for managed-equality reads that
/// carry their snapshot's format beside the reader they read.
pub(crate) async fn read_global_edge_label(
    txn: &(impl DbReadOps + Send + Sync),
    layout: LabelRowLayout,
    label: &str,
    tenant_scope: DataScope,
    budget: Option<&query_resources::Budget>,
) -> Result<bitmap::Bitmap, HelixDbError> {
    read_label_row(
        txn,
        layout,
        budget,
        || {
            label::LabelIdentity::new(label).ok().map(|identity| {
                DataKey::Data {
                    scope: tenant_scope,
                    kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabel(
                        label::EdgeLabelKey::new(identity),
                    )),
                }
                .to_bytes()
            })
        },
        || {
            DataKey::data_prefix(
                tenant_scope,
                label_hash::LegacyEdgeLabelKey::for_label(label).to_bytes(),
            )
        },
    )
    .await
}

/// Every node of `label`; see [`lookup_neighbors_by_label_admitted`] for
/// `view`.
pub(crate) async fn lookup_node_label_index_admitted(
    view: &impl LayoutView,
    label: &str,
    tenant_scope: DataScope,
    budget: Option<&query_resources::Budget>,
) -> Result<bitmap::Bitmap, HelixDbError> {
    read_node_label(
        view.reads(),
        view.compatibility().label_rows(),
        label,
        tenant_scope,
        budget,
    )
    .await
}

/// Every node of `label`, read in `layout`; see [`read_global_edge_label`].
pub(crate) async fn read_node_label(
    txn: &(impl DbReadOps + Send + Sync),
    layout: LabelRowLayout,
    label: &str,
    tenant_scope: DataScope,
    budget: Option<&query_resources::Budget>,
) -> Result<bitmap::Bitmap, HelixDbError> {
    match node_label_row_key(layout, label, tenant_scope) {
        Some(key) => bitmap::Bitmap::read(txn, &key, budget).await,
        None => bitmap::Bitmap::empty(budget),
    }
}

/// The key of `label`'s node label row, where a store of `layout` files it
/// (see [`read_label_row`]), or `None` when no such row exists: a label too
/// long for any exact key.
pub(crate) fn node_label_row_key(
    layout: LabelRowLayout,
    label: &str,
    tenant_scope: DataScope,
) -> Option<Bytes> {
    match layout {
        LabelRowLayout::Hash => Some(hash_label_key(tenant_scope, HashLabelRow::Node(label))),
        LabelRowLayout::Exact => label::LabelIdentity::new(label)
            .ok()
            .map(|identity| node_label_key(tenant_scope, identity)),
    }
}

pub(crate) async fn lookup_edge_pair_index_admitted(
    txn: &(impl DbReadOps + Send + Sync),
    from: NodeId,
    to: NodeId,
    tenant_scope: DataScope,
    budget: Option<&query_resources::Budget>,
) -> Result<bitmap::Bitmap, HelixDbError> {
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::EdgePairIndex(crate::encoding::keys::EdgePairIndexKey::new(from, to)),
    }
    .to_bytes();
    bitmap::Bitmap::read(txn, &key, budget).await
}

pub fn add_to_edge_pair_index_scoped(
    txn: &DbTransaction,
    from: NodeId,
    to: NodeId,
    edge_id: EdgeId,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::EdgePairIndex(crate::encoding::keys::EdgePairIndexKey::new(from, to)),
    }
    .to_bytes();
    stage_shared_bitmap_membership(txn, &key, edge_id, true)
}

pub async fn store_edge_endpoints_scoped(
    txn: &DbTransaction,
    edge_id: EdgeId,
    from: NodeId,
    to: NodeId,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    stage_edge_endpoints_scoped(txn, edge_id, from, to, tenant_scope).await
}

/// Stages canonical endpoint bytes through borrowed native mutation authority.
pub(crate) async fn stage_edge_endpoints_scoped(
    txn: &impl crate::transaction::Mutation,
    edge_id: EdgeId,
    from: NodeId,
    to: NodeId,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::EdgeEndpoints(EdgeEndpointsKey::new(edge_id)),
    }
    .to_bytes();
    txn.put(&key, EdgeEndpointsValue::new(from, to).encode())?;
    Ok(())
}

pub async fn get_edge_endpoints_scoped(
    txn: &(impl DbReadOps + Send + Sync),
    edge_id: EdgeId,
    tenant_scope: DataScope,
) -> Result<Option<(NodeId, NodeId)>, HelixDbError> {
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::EdgeEndpoints(EdgeEndpointsKey::new(edge_id)),
    }
    .to_bytes();
    match txn.get(&key).await? {
        Some(data) => {
            let endpoints = EdgeEndpointsValue::decode(&data)?;
            Ok(Some((endpoints.source(), endpoints.target())))
        }
        None => Ok(None),
    }
}

/// Stages endpoint removal without exposing request transaction ownership.
pub(crate) async fn stage_delete_edge_endpoints_scoped(
    txn: &impl crate::transaction::Mutation,
    edge_id: EdgeId,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::EdgeEndpoints(EdgeEndpointsKey::new(edge_id)),
    }
    .to_bytes();
    txn.delete(&key)?;
    Ok(())
}

pub async fn store_edge_properties_by_id_scoped(
    txn: &DbTransaction,
    edge_id: EdgeId,
    properties: &[Property],
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::EdgePropertyById(EdgePropertyByIdKey::new(edge_id)),
    }
    .to_bytes();
    Mutation::put_bytes(txn, key, encode_properties(properties))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::scoped_secondary_index_property;
    use proptest::prelude::*;
    use slatedb::IsolationLevel;

    /// A physical vector index name is stored in the index's metadata row,
    /// and its xxh3-64 is the index id in every key of a legacy vector index.
    #[test]
    fn vector_physical_names_and_index_ids_are_frozen() {
        let node = vector_index_name(VectorElementType::Node, "Document", "embedding");
        let edge = vector_index_name(VectorElementType::Edge, "Document", "embedding");
        let tenant = vector_tenant_index_name(
            VectorElementType::Node,
            "Document",
            "embedding",
            "tenant",
            &PropertyValue::String("acme".to_string()),
        );
        let prefix = vector_tenant_index_name_prefix(
            VectorElementType::Node,
            "Document",
            "embedding",
            "tenant",
        );
        assert_eq!(
            [
                node.as_str(),
                edge.as_str(),
                tenant.as_str(),
                prefix.as_str()
            ],
            [
                "vec:n:6eed39d58ed1b9e7:b37be1bb84a85e61",
                "vec:e:6eed39d58ed1b9e7:b37be1bb84a85e61",
                "vecmt:n:6eed39d58ed1b9e7:b37be1bb84a85e61:b20d60a585b67697:2501cdcfce0da113",
                "vecmt:n:6eed39d58ed1b9e7:b37be1bb84a85e61:b20d60a585b67697:",
            ]
        );
        assert_eq!(
            [&node, &edge, &tenant]
                .map(|name| format!("{:#018x}", vector::index_id_from_name(name))),
            [
                "0x3fd3f312701d8ca1",
                "0xc36b5f2e1b089cbd",
                "0xf9e1e4dc07f8aff1"
            ]
        );
    }

    fn current_range_bytes(direction: RangeIndexDirection, value: &PropertyValue) -> Vec<u8> {
        let crate::encoding::v2::values::property::range_index_value::RangeValueProjection::Indexed(
            value,
        ) = crate::encoding::v2::values::property::range_index_value::project_range_value(
            value, direction,
        )
        else {
            panic!("range regression fixture must be indexable");
        };
        value.encoded().to_vec()
    }

    fn current_range_key_bytes(
        direction: RangeIndexDirection,
        value: &str,
        entity_id: u64,
    ) -> Vec<u8> {
        let crate::encoding::v2::values::property::range_index_value::RangeValueProjection::Indexed(
            value,
        ) = crate::encoding::v2::values::property::range_index_value::project_range_value(
            &PropertyValue::String(value.to_string()),
            direction,
        )
        else {
            panic!("range regression fixture must be indexable");
        };
        value.entity_key_suffix(entity_id).to_vec()
    }

    fn assert_distinct_equality_identities(left: PropertyValue, right: PropertyValue) {
        use crate::encoding::v2::values::property::equality_index_value::project_equality_value;

        assert_ne!(
            project_equality_value(&left),
            project_equality_value(&right),
            "unequal typed values must retain distinct canonical identities: {left:?} and {right:?}"
        );
    }

    /// The node label row key is the row graph writes file and every node
    /// label read reads: exact `NodeLabel` keys after label identity, the
    /// retired hash `$label` equality keys before it, in either scope.
    #[test]
    fn node_label_row_keys_name_the_stored_label_rows() {
        use crate::encoding::v2::keys::scope::TenantId;
        for scope in [
            DataScope::LegacyUnscoped,
            DataScope::Tenant(TenantId::from_u128(7)),
        ] {
            assert_eq!(
                node_label_row_key(LabelRowLayout::Exact, "User", scope),
                Some(
                    DataKey::Data {
                        scope,
                        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::NodeLabel(
                            label::NodeLabelKey::new(label::LabelIdentity::new("User").unwrap()),
                        )),
                    }
                    .to_bytes()
                ),
            );
            assert_eq!(
                node_label_row_key(LabelRowLayout::Hash, "User", scope),
                Some(
                    DataKey::Data {
                        scope,
                        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::Equality(
                            label_hash::LegacyNodeLabelKey::for_label("User"),
                        )),
                    }
                    .to_bytes()
                ),
            );
            let long = "L".repeat(label::MAX_LABEL_LEN + 1);
            assert_eq!(
                node_label_row_key(LabelRowLayout::Exact, &long, scope),
                None
            );
            assert!(node_label_row_key(LabelRowLayout::Hash, &long, scope).is_some());
        }
    }

    #[test]
    fn regression_secondary_equality_canonicalization_distinguishes_bool_and_string() {
        assert_distinct_equality_identities(
            PropertyValue::Bool(true),
            PropertyValue::String("true".into()),
        );
    }

    #[test]
    fn regression_secondary_equality_canonicalization_distinguishes_integer_and_string() {
        assert_distinct_equality_identities(
            PropertyValue::I64(42),
            PropertyValue::String("00000000000000000042".into()),
        );
    }

    #[test]
    fn regression_secondary_equality_canonicalization_distinguishes_same_length_arrays() {
        assert_distinct_equality_identities(
            PropertyValue::I64Array(vec![1, 2]),
            PropertyValue::I64Array(vec![8, 9]),
        );
        assert_distinct_equality_identities(
            PropertyValue::StringArray(vec!["a".into(), "b".into()]),
            PropertyValue::StringArray(vec!["x".into(), "y".into()]),
        );
    }

    #[test]
    fn regression_secondary_equality_canonicalization_distinguishes_bytes_and_string() {
        assert_distinct_equality_identities(
            PropertyValue::Bytes(vec![1, 2]),
            PropertyValue::String("<bytes:[1, 2]>".into()),
        );
    }

    #[test]
    fn regression_secondary_equality_canonicalization_distinguishes_null_and_string() {
        assert_distinct_equality_identities(
            PropertyValue::Null,
            PropertyValue::String("null".into()),
        );
    }

    #[test]
    fn regression_secondary_equality_canonicalization_matches_semantic_numeric_equality() {
        use crate::encoding::v2::values::property::equality_index_value::project_equality_value;

        let equal_pairs = [
            (PropertyValue::I64(42), PropertyValue::F64(42.0)),
            (PropertyValue::F64(0.0), PropertyValue::F64(-0.0)),
            (PropertyValue::F32(0.0), PropertyValue::F32(-0.0)),
        ];

        for (left, right) in equal_pairs {
            assert_eq!(
                project_equality_value(&left),
                project_equality_value(&right),
                "semantically equal numeric values must share one canonical identity: {left:?} and {right:?}"
            );
        }
    }

    #[test]
    fn regression_secondary_range_ascending_values_are_prefix_framed_before_entity_ids() {
        let ordered_values = ["", "\0", "a", "a\0", "aa", "aaa"];
        let entity_ids = [
            0x0000_0000_0000_0001,
            0x4100_0000_0000_0001,
            0xFF00_0000_0000_0001,
        ];

        for pair in ordered_values.windows(2) {
            let left = current_range_key_bytes(
                RangeIndexDirection::Asc,
                pair[0],
                *entity_ids.last().unwrap(),
            );
            let right = current_range_key_bytes(RangeIndexDirection::Asc, pair[1], entity_ids[0]);
            assert!(
                left < right,
                "value framing must keep {left:?} before {right:?} regardless of entity ID"
            );
        }

        for pair in entity_ids.windows(2) {
            assert!(
                current_range_key_bytes(RangeIndexDirection::Asc, "a", pair[0])
                    < current_range_key_bytes(RangeIndexDirection::Asc, "a", pair[1]),
                "equal values must use entity ID as the deterministic tie-breaker"
            );
            assert!(
                current_range_key_bytes(RangeIndexDirection::Desc, "a", pair[0])
                    < current_range_key_bytes(RangeIndexDirection::Desc, "a", pair[1]),
                "descending values must retain ascending entity-ID tie-breaking"
            );
        }

        for pair in ordered_values.windows(2) {
            assert!(
                current_range_key_bytes(
                    RangeIndexDirection::Desc,
                    pair[0],
                    *entity_ids.last().unwrap(),
                ) > current_range_key_bytes(RangeIndexDirection::Desc, pair[1], entity_ids[0]),
                "descending encoding must exactly reverse value order"
            );
        }
    }

    #[test]
    fn regression_property_hash_collision_fixture_is_exact() {
        let first = scoped_secondary_index_property("User", "property_16755");
        let second = scoped_secondary_index_property("User", "property_36911");

        assert_eq!(first, "User\u{1f}property_16755");
        assert_eq!(second, "User\u{1f}property_36911");
        assert_ne!(first, second);
        assert_eq!(
            hash_property_name(&first),
            hash_property_name(&second),
            "the fixture must retain the confirmed legacy 32-bit collision"
        );
    }

    #[test]
    fn regression_exact_numeric_semantics_do_not_round_i64_through_f64() {
        let exactly_representable = PropertyValue::I64(9_007_199_254_740_992);
        let next_integer = PropertyValue::I64(9_007_199_254_740_993);
        let float = PropertyValue::F64(9_007_199_254_740_992.0);

        assert!(exactly_representable.eq_value(&float));
        assert!(float.eq_value(&exactly_representable));
        assert!(!next_integer.eq_value(&float));
        assert!(!float.eq_value(&next_integer));
        assert_eq!(
            exactly_representable.compare(&next_integer),
            Some(std::cmp::Ordering::Less)
        );
        assert_eq!(
            next_integer.compare(&float),
            Some(std::cmp::Ordering::Greater)
        );
        assert_eq!(float.compare(&next_integer), Some(std::cmp::Ordering::Less));
    }

    #[test]
    fn regression_secondary_range_encoding_handles_integer_extremes_and_sign_transitions() {
        let ordered = [i64::MIN, -10, -2, -1, 0, 1, 2, 10, i64::MAX];
        for pair in ordered.windows(2) {
            let left = PropertyValue::I64(pair[0]);
            let right = PropertyValue::I64(pair[1]);
            assert!(
                current_range_bytes(RangeIndexDirection::Asc, &left)
                    < current_range_bytes(RangeIndexDirection::Asc, &right),
                "ascending bytes must preserve {left:?} < {right:?}"
            );
            assert!(
                current_range_bytes(RangeIndexDirection::Desc, &left)
                    > current_range_bytes(RangeIndexDirection::Desc, &right),
                "descending bytes must reverse {left:?} < {right:?}"
            );
        }
    }

    #[test]
    fn regression_secondary_range_encoding_handles_float_boundaries() {
        let ordered = [
            f64::NEG_INFINITY,
            -1.0e100,
            -10.0,
            -1.0,
            -f64::MIN_POSITIVE,
            -0.0,
            f64::from_bits(1),
            f64::MIN_POSITIVE,
            1.0,
            10.0,
            1.0e100,
            f64::INFINITY,
        ];
        for pair in ordered.windows(2) {
            let left = PropertyValue::F64(pair[0]);
            let right = PropertyValue::F64(pair[1]);
            assert!(
                left.compare(&right) == Some(std::cmp::Ordering::Less),
                "fixture must be in semantic order: {left:?} < {right:?}"
            );
            assert!(
                current_range_bytes(RangeIndexDirection::Asc, &left)
                    < current_range_bytes(RangeIndexDirection::Asc, &right),
                "ascending bytes must preserve {left:?} < {right:?}"
            );
            assert!(
                current_range_bytes(RangeIndexDirection::Desc, &left)
                    > current_range_bytes(RangeIndexDirection::Desc, &right),
                "descending bytes must reverse {left:?} < {right:?}"
            );
        }
    }

    proptest! {
        #[test]
        fn regression_secondary_range_i64_encoding_is_monotonic(left in any::<i64>(), right in any::<i64>()) {
            let left_value = PropertyValue::I64(left);
            let right_value = PropertyValue::I64(right);
            prop_assert_eq!(
                current_range_bytes(RangeIndexDirection::Asc, &left_value)
                    .cmp(&current_range_bytes(RangeIndexDirection::Asc, &right_value)),
                left.cmp(&right),
            );
            prop_assert_eq!(
                current_range_bytes(RangeIndexDirection::Desc, &left_value)
                    .cmp(&current_range_bytes(RangeIndexDirection::Desc, &right_value)),
                right.cmp(&left),
            );
        }

        #[test]
        fn regression_secondary_range_f64_encoding_is_monotonic(
            left in any::<f64>().prop_filter("range values exclude NaN", |value| !value.is_nan()),
            right in any::<f64>().prop_filter("range values exclude NaN", |value| !value.is_nan()),
        ) {
            let left_value = PropertyValue::F64(left);
            let right_value = PropertyValue::F64(right);
            let semantic = left.partial_cmp(&right).expect("non-NaN values are comparable");
            prop_assert_eq!(
                current_range_bytes(RangeIndexDirection::Asc, &left_value)
                    .cmp(&current_range_bytes(RangeIndexDirection::Asc, &right_value)),
                semantic,
            );
            prop_assert_eq!(
                current_range_bytes(RangeIndexDirection::Desc, &left_value)
                    .cmp(&current_range_bytes(RangeIndexDirection::Desc, &right_value)),
                semantic.reverse(),
            );
        }
    }

    #[test]
    fn test_roaring_treemap_roundtrip() {
        let mut bitmap = RoaringTreemap::new();
        bitmap.insert(1);
        bitmap.insert(100);
        bitmap.insert(1000);

        let encoded = encode_roaring_treemap(&bitmap);
        let decoded = decode_roaring_treemap(&encoded).unwrap();

        assert_eq!(bitmap, decoded);
    }

    #[test]
    fn roaring_treemap_decode_rejects_malformed_bytes() {
        assert!(decode_roaring_treemap(b"not a bitmap").is_err());
    }

    /// A tenant-scoped index name embeds the hash of its tenant value, so the
    /// hash of every value variant is stored. Also pins the hash of a label
    /// or property name inside those names.
    #[test]
    fn index_name_component_hashes_are_frozen() {
        assert_eq!(
            ["Document", "embedding", "tenant", ""].map(hash_index_component),
            [
                0x6eed_39d5_8ed1_b9e7,
                0xb37b_e1bb_84a8_5e61,
                0xb20d_60a5_85b6_7697,
                0x3040_6ea5_23c5_3def,
            ]
        );
        let values = [
            PropertyValue::Null,
            PropertyValue::Bool(true),
            PropertyValue::I64(-7),
            PropertyValue::DateTime(-7),
            PropertyValue::F64(1.5),
            PropertyValue::F32(1.5),
            PropertyValue::String("acme".to_string()),
            PropertyValue::Bytes(vec![0, 1, 255]),
            PropertyValue::I64Array(vec![-1, 7]),
            PropertyValue::F64Array(vec![-0.0, 1.5]),
            PropertyValue::F32Array(vec![-0.0, 1.5]),
            PropertyValue::StringArray(vec!["a".to_string(), "bc".to_string()]),
            PropertyValue::Array(vec![PropertyValue::Null, PropertyValue::I64(1)]),
            PropertyValue::DateTimeArray(vec![-1, 7]),
            PropertyValue::Object(
                [
                    ("a".to_string(), PropertyValue::Bool(false)),
                    ("b".to_string(), PropertyValue::String("x".to_string())),
                ]
                .into_iter()
                .collect(),
            ),
        ];
        assert_eq!(
            values
                .iter()
                .map(|value| format!("{:#018x}", hash_property_value_component(value)))
                .collect::<Vec<_>>(),
            [
                "0x68a914128e01e473",
                "0x4bf43d25556ce9c0",
                "0x06878f6ecb54071a",
                "0x15e8bdb344a6381a",
                "0xa113a0edeac85136",
                "0x3c7afadc0bb6fdd2",
                "0x2501cdcfce0da113",
                "0xb599ea15f0ec7159",
                "0x0bd976b47d93a1a6",
                "0xb1960e16d9ed781f",
                "0x53bf9ff5fb31a404",
                "0x85a298763dc73c2c",
                "0x233102745542f343",
                "0xf3c8965d0e9d4a35",
                "0x06213ebc90656e9f",
            ]
        );
    }

    #[test]
    fn property_value_hash_distinguishes_variant_types() {
        assert_ne!(
            hash_property_value_component(&PropertyValue::Bool(true)),
            hash_property_value_component(&PropertyValue::I64(1))
        );
        assert_ne!(
            hash_property_value_component(&PropertyValue::F64(1.0)),
            hash_property_value_component(&PropertyValue::F32(1.0))
        );
    }

    /// Tenant-scoped index names embed this hash. A typed datetime list names
    /// the same index as the generic array of datetimes it used to be stored as.
    #[test]
    fn property_value_hash_of_a_datetime_list_is_its_generic_array_hash() {
        assert_eq!(
            hash_property_value_component(&PropertyValue::DateTimeArray(vec![-1, 7])),
            hash_property_value_component(&PropertyValue::Array(vec![
                PropertyValue::DateTime(-1),
                PropertyValue::DateTime(7),
            ]))
        );
        assert_ne!(
            hash_property_value_component(&PropertyValue::DateTimeArray(vec![-1, 7])),
            hash_property_value_component(&PropertyValue::I64Array(vec![-1, 7]))
        );
    }
    #[tokio::test]
    async fn node_equality_index_is_tenant_scoped_and_reports_malformed_bitmaps() {
        let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
            database: "search-node-equality-tenant-and-malformed".to_string(),
        })
        .await
        .expect("db opens");
        let txn = db
            .inner_db()
            .begin(IsolationLevel::Snapshot)
            .expect("transaction starts");
        let tenant_a =
            crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000A")
                .expect("valid tenant");
        let tenant_b =
            crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000B")
                .expect("valid tenant");
        let scope_a = DataScope::Tenant(tenant_a);
        let scope_b = DataScope::Tenant(tenant_b);

        add_to_equality_index_scoped(&txn, "status", "active", 10, scope_a)
            .expect("tenant a equality write succeeds");
        add_to_equality_index_scoped(&txn, "status", "active", 20, scope_b)
            .expect("tenant b equality write succeeds");

        assert_eq!(
            lookup_equality_index_scoped(&txn, "status", "active", scope_a)
                .await
                .expect("tenant a lookup succeeds"),
            vec![10]
        );
        assert_eq!(
            lookup_equality_index_scoped(&txn, "status", "active", scope_b)
                .await
                .expect("tenant b lookup succeeds"),
            vec![20]
        );
        assert!(lookup_equality_index(&txn, "status", "active")
            .await
            .expect("legacy lookup succeeds")
            .is_empty());

        let malformed_key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::PropertyIndex(PropertyIndexKey::Equality(EqualityIndexKey::new(
                hash_property_name("broken"),
                hash_property_value("value"),
            ))),
        }
        .to_bytes();
        txn.put(&malformed_key, Bytes::from_static(b"not a roaring bitmap"))
            .expect("malformed bitmap write succeeds");

        assert!(lookup_equality_index(&txn, "broken", "value")
            .await
            .expect_err("malformed bitmap should fail")
            .to_string()
            .contains("Failed to decode RoaringTreemap"));
    }

    #[tokio::test]
    async fn shared_bitmap_staging_never_reads_a_corrupt_row() {
        for present in [false, true] {
            let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
                database: format!("search-corrupt-shared-bitmap-{present}"),
            })
            .await
            .expect("db opens");
            let key = DataKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: DataKeyKind::PropertyIndex(PropertyIndexKey::Equality(
                    EqualityIndexKey::new(
                        hash_property_name("status"),
                        hash_property_value("corrupt"),
                    ),
                )),
            }
            .to_bytes();
            let corrupt = Bytes::from_static(b"not-a-shared-bitmap");
            db.inner_db().put(&key, corrupt.clone()).await.unwrap();

            let txn = db
                .inner_db()
                .begin(IsolationLevel::SerializableSnapshot)
                .unwrap();
            stage_shared_bitmap_membership(&txn, &key, 7, present)
                .unwrap_or_else(|error| panic!("present={present}: {error}"));
            assert!(txn.get(&key).await.is_err(), "present={present}");
            txn.rollback();
            assert_eq!(db.inner_db().get(&key).await.unwrap(), Some(corrupt));
            db.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn concurrent_bitmap_inserts_cover_every_family_and_tenant_scope() {
        const INSERTS_PER_TENANT: u64 = 16;

        let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
            database: "search-concurrent-bitmap-families".to_string(),
        })
        .await
        .expect("db opens");
        let tenant_a =
            crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000A")
                .expect("valid tenant");
        let tenant_b =
            crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000B")
                .expect("valid tenant");
        let normal_property = scoped_secondary_index_property("User", "status");

        for (scope, node_start, edge_start) in [
            (DataScope::Tenant(tenant_a), 1_000_u64, 10_000_u64),
            (DataScope::Tenant(tenant_b), 2_000_u64, 20_000_u64),
        ] {
            let mut transactions = Vec::new();
            for offset in 0..INSERTS_PER_TENANT {
                let node_id = node_start + offset;
                let edge_id = edge_start + offset;
                let txn = db
                    .inner_db()
                    .begin(IsolationLevel::SerializableSnapshot)
                    .expect("transaction starts");

                add_to_equality_index_scoped(&txn, "$label", "User", node_id, scope)
                    .expect("node label insert succeeds");
                add_to_equality_index_scoped(&txn, &normal_property, "active", node_id, scope)
                    .expect("node equality insert succeeds");
                add_to_edge_label_index_scoped(&txn, 31, node_id + 30_000, "FOLLOWS", scope)
                    .expect("outgoing edge-label insert succeeds");
                add_to_edge_label_index_scoped(&txn, node_id + 40_000, 32, "FOLLOWS", scope)
                    .expect("incoming edge-label insert succeeds");
                add_to_edge_equality_index_scoped(&txn, 41, 42, edge_id, "status", "active", scope)
                    .expect("edge equality insert succeeds");
                add_to_global_edge_label_index_scoped(&txn, "FOLLOWS", edge_id, scope)
                    .expect("global edge-label insert succeeds");
                add_to_edge_pair_index_scoped(&txn, 51, 52, edge_id, scope)
                    .expect("edge-pair insert succeeds");
                transactions.push(txn);
            }

            for result in
                futures::future::join_all(transactions.into_iter().map(|txn| txn.commit())).await
            {
                result.expect("commutative bitmap transaction commits");
            }
        }

        let read = db
            .inner_db()
            .begin(IsolationLevel::Snapshot)
            .expect("read transaction starts");
        for (scope, node_start, edge_start) in [
            (DataScope::Tenant(tenant_a), 1_000_u64, 10_000_u64),
            (DataScope::Tenant(tenant_b), 2_000_u64, 20_000_u64),
        ] {
            let expected_nodes = (node_start..node_start + INSERTS_PER_TENANT).collect::<Vec<_>>();
            let expected_edges = (edge_start..edge_start + INSERTS_PER_TENANT).collect::<Vec<_>>();

            assert_eq!(
                lookup_equality_index_scoped(&read, "$label", "User", scope)
                    .await
                    .expect("node-label lookup succeeds"),
                expected_nodes,
            );
            assert_eq!(
                lookup_equality_index_scoped(&read, &normal_property, "active", scope)
                    .await
                    .expect("node-equality lookup succeeds"),
                expected_nodes,
            );
            assert_eq!(
                lookup_out_neighbors_by_label_scoped(&read, 31, "FOLLOWS", scope)
                    .await
                    .expect("outgoing edge-label lookup succeeds")
                    .iter()
                    .collect::<Vec<_>>(),
                expected_nodes
                    .iter()
                    .map(|node_id| node_id + 30_000)
                    .collect::<Vec<_>>(),
            );
            assert_eq!(
                lookup_in_neighbors_by_label_scoped(&read, 32, "FOLLOWS", scope)
                    .await
                    .expect("incoming edge-label lookup succeeds")
                    .iter()
                    .collect::<Vec<_>>(),
                expected_nodes
                    .iter()
                    .map(|node_id| node_id + 40_000)
                    .collect::<Vec<_>>(),
            );
            assert_eq!(
                lookup_edges_out_by_equality_scoped(&read, 41, "status", "active", scope,)
                    .await
                    .expect("outgoing edge-equality lookup succeeds")
                    .iter()
                    .collect::<Vec<_>>(),
                expected_edges,
            );
            assert_eq!(
                lookup_edges_in_by_equality_scoped(&read, 42, "status", "active", scope)
                    .await
                    .expect("incoming edge-equality lookup succeeds")
                    .iter()
                    .collect::<Vec<_>>(),
                expected_edges,
            );
            assert_eq!(
                lookup_global_edge_equality_index_scoped(&read, "status", "active", scope,)
                    .await
                    .expect("global edge-equality lookup succeeds")
                    .iter()
                    .collect::<Vec<_>>(),
                expected_edges,
            );
            assert_eq!(
                lookup_global_edge_label_index_scoped(&read, "FOLLOWS", scope)
                    .await
                    .expect("global edge-label lookup succeeds")
                    .iter()
                    .collect::<Vec<_>>(),
                expected_edges,
            );
            assert_eq!(
                lookup_edge_pair_index_scoped(&read, 51, 52, scope)
                    .await
                    .expect("edge-pair lookup succeeds")
                    .iter()
                    .collect::<Vec<_>>(),
                expected_edges,
            );
        }
        assert!(
            lookup_equality_index(&read, "$label", "User")
                .await
                .expect("legacy node-label lookup succeeds")
                .is_empty(),
            "tenant writes must not leak into the legacy scope",
        );
    }

    #[tokio::test]
    async fn bitmap_disjoint_insert_and_remove_commit_in_both_orders() {
        let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
            database: "search-bitmap-insert-remove-races".to_string(),
        })
        .await
        .expect("db opens");

        for (value, insert_commits_first) in [("insert-first", true), ("remove-first", false)] {
            let seed = db
                .inner_db()
                .begin(IsolationLevel::SerializableSnapshot)
                .expect("seed transaction starts");
            add_to_equality_index(&seed, "race", value, 1).expect("seed insert succeeds");
            seed.commit().await.expect("seed transaction commits");

            let insert = db
                .inner_db()
                .begin(IsolationLevel::SerializableSnapshot)
                .expect("insert transaction starts");
            let remove = db
                .inner_db()
                .begin(IsolationLevel::SerializableSnapshot)
                .expect("remove transaction starts");
            add_to_equality_index(&insert, "race", value, 2).expect("racing insert buffers");
            remove_from_equality_index(&remove, "race", value, 1).expect("racing removal buffers");

            if insert_commits_first {
                insert.commit().await.expect("insert commits first");
                remove.commit().await.expect("disjoint removal commits");
            } else {
                remove.commit().await.expect("removal commits first");
                insert.commit().await.expect("disjoint insert commits");
            }
        }

        let read = db
            .inner_db()
            .begin(IsolationLevel::Snapshot)
            .expect("read transaction starts");
        assert_eq!(
            lookup_equality_index(&read, "race", "insert-first")
                .await
                .expect("insert-first lookup succeeds"),
            vec![2],
        );
        assert_eq!(
            lookup_equality_index(&read, "race", "remove-first")
                .await
                .expect("remove-first lookup succeeds"),
            vec![2]
        );
        drop(read);
        db.close().await.unwrap();
    }
    #[tokio::test]
    async fn global_edge_secondary_cleanup_preserves_direction_and_unrelated_properties() {
        const ZERO_PREFIX_ID: u64 = 0x0000_0000_0000_0001;
        const ASCII_PREFIX_ID: u64 = 0x4100_0000_0000_0001;
        const FF_PREFIX_ID: u64 = 0xFF00_0000_0000_0001;

        let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
            database: "search-global-edge-secondary-cleanup".to_string(),
        })
        .await
        .expect("db opens");
        let txn = db
            .inner_db()
            .begin(IsolationLevel::Snapshot)
            .expect("transaction starts");

        for (value, edge_id) in [
            ("", ZERO_PREFIX_ID),
            ("\0", ASCII_PREFIX_ID),
            ("a\0", FF_PREFIX_ID),
        ] {
            add_to_edge_equality_index(&txn, 1, 2, edge_id, "target", value)
                .expect("target edge equality row stages");
            add_to_edge_range_index_with_direction(
                &txn,
                1,
                2,
                edge_id,
                "target",
                value,
                RangeIndexDirection::Asc,
            )
            .await
            .expect("target ascending edge range row stages");
        }
        add_to_edge_equality_index(&txn, 1, 2, 7, "other", "a\0")
            .expect("unrelated edge equality row stages");
        add_to_edge_range_index_with_direction(
            &txn,
            1,
            2,
            7,
            "other",
            "a\0",
            RangeIndexDirection::Asc,
        )
        .await
        .expect("unrelated ascending edge range row stages");
        add_to_edge_range_index_with_direction(
            &txn,
            1,
            2,
            FF_PREFIX_ID,
            "target",
            "descending",
            RangeIndexDirection::Desc,
        )
        .await
        .expect("target descending edge range row stages");

        delete_edge_equality_index_entries_for_property(&txn, "target")
            .await
            .expect("directional equality cleanup succeeds");
        assert!(lookup_edges_out_by_equality(&txn, 1, "target", "\0")
            .await
            .expect("directional equality reads")
            .is_empty());
        assert!(
            lookup_global_edge_equality_index(&txn, "target", "\0")
                .await
                .expect("global equality reads")
                .contains(ASCII_PREFIX_ID),
            "directional cleanup must retain its existing global-lane contract"
        );
        delete_global_edge_equality_index_entries_for_property(&txn, "target")
            .await
            .expect("global equality cleanup succeeds");
        for value in ["", "\0", "a\0"] {
            assert!(lookup_global_edge_equality_index(&txn, "target", value)
                .await
                .expect("cleaned global equality reads")
                .is_empty());
        }
        assert!(lookup_global_edge_equality_index(&txn, "other", "a\0")
            .await
            .expect("unrelated global equality reads")
            .contains(7));

        delete_edge_range_index_entries_for_property_with_direction(
            &txn,
            "target",
            RangeIndexDirection::Asc,
        )
        .await
        .expect("directional ascending range cleanup succeeds");
        assert_eq!(
            scan_global_edge_range_index_all_with_direction_limited(
                &txn,
                "target",
                RangeIndexDirection::Asc,
                None,
            )
            .await
            .expect("global ascending range reads")
            .len(),
            3,
            "directional cleanup must retain its existing global-lane contract"
        );
        delete_global_edge_range_index_entries_for_property_with_direction(
            &txn,
            "target",
            RangeIndexDirection::Asc,
        )
        .await
        .expect("global ascending range cleanup succeeds");
        assert!(scan_global_edge_range_index_all_with_direction_limited(
            &txn,
            "target",
            RangeIndexDirection::Asc,
            None,
        )
        .await
        .expect("cleaned global ascending range reads")
        .is_empty());
        assert_eq!(
            scan_global_edge_range_index_all_with_direction_limited(
                &txn,
                "target",
                RangeIndexDirection::Desc,
                None,
            )
            .await
            .expect("opposite global range direction reads"),
            vec![FF_PREFIX_ID]
        );
        assert_eq!(
            scan_global_edge_range_index_all_with_direction_limited(
                &txn,
                "other",
                RangeIndexDirection::Asc,
                None,
            )
            .await
            .expect("unrelated global range reads"),
            vec![7]
        );
    }

    #[tokio::test]
    async fn bulk_index_cleanup_and_global_label_removal_preserve_unrelated_rows() {
        let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
            database: "search-bulk-index-cleanup".to_string(),
        })
        .await
        .expect("db opens");
        let txn = db
            .inner_db()
            .begin(IsolationLevel::Snapshot)
            .expect("transaction starts");

        add_to_equality_index(&txn, "status", "active", 1).unwrap();
        add_to_equality_index(&txn, "other", "active", 2).unwrap();
        delete_equality_index_entries_for_property(&txn, "status")
            .await
            .unwrap();
        assert!(lookup_equality_index(&txn, "status", "active")
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            lookup_equality_index(&txn, "other", "active")
                .await
                .unwrap(),
            vec![2]
        );

        add_to_range_index(&txn, "score", "001", 1).await.unwrap();
        add_to_range_index_with_direction(&txn, "score", "002", 2, RangeIndexDirection::Desc)
            .await
            .unwrap();
        delete_range_index_entries_for_property_with_direction(
            &txn,
            "score",
            RangeIndexDirection::Asc,
        )
        .await
        .unwrap();
        assert!(scan_range_index(&txn, RangeIndexDirection::Asc, "score")
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            scan_range_index(&txn, RangeIndexDirection::Desc, "score")
                .await
                .unwrap(),
            vec![2]
        );
        delete_range_index_entries_for_property_with_direction(
            &txn,
            "score",
            RangeIndexDirection::Desc,
        )
        .await
        .unwrap();
        assert!(scan_range_index(&txn, RangeIndexDirection::Desc, "score")
            .await
            .unwrap()
            .is_empty());

        add_to_edge_equality_index(&txn, 1, 2, 10, "status", "active").unwrap();
        add_to_edge_equality_index(&txn, 1, 3, 11, "other", "active").unwrap();
        delete_edge_equality_index_entries_for_property(&txn, "status")
            .await
            .unwrap();
        assert!(lookup_edges_out_by_equality(&txn, 1, "status", "active")
            .await
            .unwrap()
            .is_empty());
        assert!(lookup_global_edge_equality_index(&txn, "status", "active")
            .await
            .unwrap()
            .contains(10));
        assert!(lookup_global_edge_equality_index(&txn, "other", "active")
            .await
            .unwrap()
            .contains(11));

        add_to_global_edge_label_index(&txn, "FOLLOWS", 20).unwrap();
        add_to_global_edge_label_index(&txn, "FOLLOWS", 21).unwrap();
        remove_from_global_edge_label_index(&txn, "FOLLOWS", 20).unwrap();
        remove_from_global_edge_label_index(&txn, "FOLLOWS", 99).unwrap();
        assert_eq!(
            lookup_global_edge_label_index(&txn, "FOLLOWS")
                .await
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![21]
        );
    }

    #[tokio::test]
    async fn edge_label_indexes_use_hashed_encoding_keys() {
        let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
            database: "search-edge-label-hashed-keys".to_string(),
        })
        .await
        .expect("db opens");
        let txn = db
            .inner_db()
            .begin(IsolationLevel::Snapshot)
            .expect("transaction starts");
        let label = label::LabelIdentity::new("FOLLOWS").unwrap();

        add_to_edge_label_index(&txn, 1, 2, "FOLLOWS").expect("neighbor index write succeeds");
        add_to_global_edge_label_index(&txn, "FOLLOWS", 99)
            .expect("global label index write succeeds");

        let out_key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabelNeighbor(
                label::EdgeLabelNeighborKey::new(EdgeRangeDirection::Out, 1, label),
            )),
        }
        .to_bytes();
        let in_key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabelNeighbor(
                label::EdgeLabelNeighborKey::new(EdgeRangeDirection::In, 2, label),
            )),
        }
        .to_bytes();
        let global_key = DataKey::Data {
            scope: DataScope::LegacyUnscoped,
            kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabel(
                label::EdgeLabelKey::new(label),
            )),
        }
        .to_bytes();

        let mut expected_out_key = vec![0x03, 0x13, 0x00];
        expected_out_key.extend_from_slice(&1u64.to_be_bytes());
        label.encode_into(&mut expected_out_key);
        let mut expected_in_key = vec![0x03, 0x13, 0x01];
        expected_in_key.extend_from_slice(&2u64.to_be_bytes());
        label.encode_into(&mut expected_in_key);
        let mut expected_global_key = vec![0x03, 0x12];
        label.encode_into(&mut expected_global_key);

        assert_eq!(out_key.as_ref(), expected_out_key.as_slice());
        assert_eq!(in_key.as_ref(), expected_in_key.as_slice());
        assert_eq!(global_key.as_ref(), expected_global_key.as_slice());
        assert!(txn.get(&out_key).await.expect("out get succeeds").is_some());
        assert!(txn.get(&in_key).await.expect("in get succeeds").is_some());
        assert!(txn
            .get(&global_key)
            .await
            .expect("global get succeeds")
            .is_some());
        assert!(lookup_out_neighbors_by_label(&txn, 1, "FOLLOWS")
            .await
            .expect("out lookup succeeds")
            .contains(2));
        assert!(lookup_in_neighbors_by_label(&txn, 2, "FOLLOWS")
            .await
            .expect("in lookup succeeds")
            .contains(1));
        assert!(lookup_global_edge_label_index(&txn, "FOLLOWS")
            .await
            .expect("global lookup succeeds")
            .contains(99));
    }

    #[tokio::test]
    async fn edge_label_indexes_are_tenant_scoped() {
        let db = crate::HelixDB::open(crate::HelixDbSource::InMemory {
            database: "search-edge-label-tenant-scoped".to_string(),
        })
        .await
        .expect("db opens");
        let txn = db
            .inner_db()
            .begin(IsolationLevel::Snapshot)
            .expect("transaction starts");
        let tenant_a =
            crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000A")
                .expect("valid tenant");
        let tenant_b =
            crate::encoding::keys::scope::TenantId::from_ulid_str("0000000000000000000000000B")
                .expect("valid tenant");
        let scope_a = DataScope::Tenant(tenant_a);
        let scope_b = DataScope::Tenant(tenant_b);

        add_to_edge_label_index_scoped(&txn, 1, 2, "FOLLOWS", scope_a)
            .expect("tenant neighbor index write succeeds");
        add_to_global_edge_label_index_scoped(&txn, "FOLLOWS", 99, scope_a)
            .expect("tenant global label index write succeeds");

        assert!(
            lookup_out_neighbors_by_label_scoped(&txn, 1, "FOLLOWS", scope_a)
                .await
                .expect("tenant a out lookup succeeds")
                .contains(2)
        );
        assert!(
            lookup_out_neighbors_by_label_scoped(&txn, 1, "FOLLOWS", scope_b)
                .await
                .expect("tenant b out lookup succeeds")
                .is_empty()
        );
        assert!(
            lookup_global_edge_label_index_scoped(&txn, "FOLLOWS", scope_a)
                .await
                .expect("tenant a global lookup succeeds")
                .contains(99)
        );
        assert!(
            lookup_global_edge_label_index_scoped(&txn, "FOLLOWS", scope_b)
                .await
                .expect("tenant b global lookup succeeds")
                .is_empty()
        );
    }
}
