//! Equality and label row writers for fixtures that seed graph rows directly.
//!
//! Tests, `index-lifecycle-testing` and `production-scale` stage these rows
//! here; production stages them through graph writes.

use slatedb::DbTransaction;

use crate::encoding::indexes::equality::EqualityIndexKey;
use crate::encoding::indexes::{hash_property_name, hash_property_value, label};
use crate::encoding::keys::scope::DataScope;
use crate::encoding::v2::keys::indexes::PropertyIndexKey;
use crate::encoding::v2::keys::{DataKey, DataKeyKind};
use crate::encoding::{EdgeId, NodeId};
use crate::error::HelixDbError;

/// Adds `node_id` to the `property` = `value` equality row. `$label` is
/// served by the node label index, so it stages `value`'s label row instead.
pub(crate) fn add_to_equality_index_scoped(
    txn: &DbTransaction,
    property: &str,
    value: &str,
    node_id: NodeId,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    if property == super::NODE_LABEL_PROPERTY {
        let key = super::node_label_key(tenant_scope, label::LabelIdentity::new(value)?);
        return super::stage_shared_bitmap_membership(txn, &key, node_id, true);
    }
    let key = DataKey::Data {
        scope: tenant_scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::Equality(EqualityIndexKey::new(
            hash_property_name(property),
            hash_property_value(value),
        ))),
    }
    .to_bytes();

    super::stage_shared_bitmap_membership(txn, &key, node_id, true)
}

/// Removes `node_id` from the `property` = `value` equality row; `$label`
/// is the node label index, as for [`add_to_equality_index_scoped`].
pub(crate) fn remove_from_equality_index_scoped(
    txn: &DbTransaction,
    property: &str,
    value: &str,
    node_id: NodeId,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    if property == super::NODE_LABEL_PROPERTY {
        // A label too long for any key was never admitted, so no row holds it.
        let Ok(identity) = label::LabelIdentity::new(value) else {
            return Ok(());
        };
        return super::stage_shared_bitmap_membership(
            txn,
            &super::node_label_key(tenant_scope, identity),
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

    super::stage_shared_bitmap_membership(txn, &key, node_id, false)
}

/// Stages `entity_id` joining (`present`) or leaving one retired hash-keyed
/// label row, as a graph write on a store that still files hash rows does,
/// for fixtures that write graph rows directly.
pub(crate) fn stage_hash_label_membership(
    txn: &DbTransaction,
    row: super::HashLabelRow<'_>,
    entity_id: u64,
    present: bool,
    tenant_scope: DataScope,
) -> Result<(), HelixDbError> {
    super::stage_shared_bitmap_membership(
        txn,
        &super::hash_label_key(tenant_scope, row),
        entity_id,
        present,
    )
}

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
    super::stage_shared_bitmap_membership(txn, &key, edge_id, false)
}
