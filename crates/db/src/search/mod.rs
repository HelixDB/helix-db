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

#[cfg(any(
    test,
    feature = "index-lifecycle-testing",
    feature = "production-scale"
))]
mod label_fixtures;
pub(crate) mod substring;
#[cfg(test)]
mod test_support;
pub mod text;
pub mod vector;

#[cfg(any(
    test,
    feature = "index-lifecycle-testing",
    feature = "production-scale"
))]
pub(crate) use label_fixtures::*;
#[cfg(test)]
pub(crate) use test_support::*;

use bytes::Bytes;
use roaring::RoaringTreemap;
use slatedb::DbTransaction;

use crate::config::{TextElementType, VectorElementType};
use crate::encoding::indexes::equality::{
    scans::{EdgeEqualityScanPrefix, EqualityScanPrefix, GlobalEdgeEqualityScanPrefix},
    EdgeEqualityIndexKey,
};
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
#[cfg(any(
    test,
    feature = "index-lifecycle-testing",
    feature = "production-scale"
))]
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
pub(crate) fn vector_tenant_index_name(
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
pub(crate) fn vector_tenant_index_name_prefix(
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

pub(crate) fn make_text_index_manifest_prefix_scoped(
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
pub(crate) fn decode_roaring_treemap(data: &[u8]) -> Result<RoaringTreemap, HelixDbError> {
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

fn edge_range_index_direction(direction: RangeIndexDirection) -> EdgeRangeIndexDirection {
    match direction {
        RangeIndexDirection::Asc => EdgeRangeIndexDirection::Asc,
        RangeIndexDirection::Desc => EdgeRangeIndexDirection::Desc,
    }
}

/// Delete all node equality index rows for a property; `$label` deletes the
/// node label index.
pub(crate) async fn delete_equality_index_entries_for_property(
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
pub(crate) async fn delete_range_index_entries_for_property_with_direction(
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
pub(crate) async fn delete_edge_equality_index_entries_for_property(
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
pub(crate) async fn delete_edge_range_index_entries_for_property_with_direction(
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

pub(crate) fn add_to_edge_label_index_scoped(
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

pub(crate) fn add_to_global_edge_label_index_scoped(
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

pub(crate) fn add_to_edge_pair_index_scoped(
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

pub(crate) async fn get_edge_endpoints_scoped(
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

pub(crate) async fn store_edge_properties_by_id_scoped(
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
mod tests;
