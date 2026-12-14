//! Storage index lookup contracts for executable access.
//!
//! Configured secondary indexes retain their deployed physical lookup path.
//! Canonical V2 identities and generation-qualified physical rows are resolved
//! through the same stable request snapshot.

use crate::query_resources::{self, bitmap};
use helix_planner::{catalog, ir};

use super::super::stream::ast_to_db_value;
use super::super::ExecutionContext;
use crate::encoding::property::property_value::PropertyValue as DbPropertyValue;
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::repository::LayoutView;
#[cfg(test)]
use crate::index_lifecycle::repository::ReaderStorageCompatibility;
#[cfg(test)]
use crate::HelixStorage;
#[cfg(test)]
use slatedb::{Db, DbReadOps};

/// A live storage handle a test reads outside any request view, in the
/// format its owner has observed.
#[cfg(test)]
struct LiveView<'a, R> {
    reads: &'a R,
    compatibility: ReaderStorageCompatibility,
}

#[cfg(test)]
impl<'a, R> LiveView<'a, R> {
    /// A live reader, which reads the format its database last observed.
    const fn reader(reads: &'a R, compatibility: ReaderStorageCompatibility) -> Self {
        Self {
            reads,
            compatibility,
        }
    }
}

#[cfg(test)]
impl<'a> LiveView<'a, Db> {
    /// A live writer, which only serves a current store.
    const fn writer(reads: &'a Db) -> Self {
        Self {
            reads,
            compatibility: ReaderStorageCompatibility::Current,
        }
    }
}

#[cfg(test)]
impl<R: DbReadOps + Send + Sync> LayoutView for LiveView<'_, R> {
    type Reads = R;

    fn reads(&self) -> &R {
        self.reads
    }

    fn compatibility(&self) -> ReaderStorageCompatibility {
        self.compatibility
    }
}

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter) fn index_value(
        &self,
        value: &ir::IndexValue,
    ) -> Result<DbPropertyValue> {
        match value {
            ir::IndexValue::Literal(value) => {
                Ok(ast_to_db_value(value.as_property_value().clone()))
            }
            ir::IndexValue::Param(param) => self.param_value(param),
            ir::IndexValue::ParamSet(values) => self.param_value(values.param()),
            ir::IndexValue::LiteralSet(values) => {
                Ok(ast_to_db_value(helix_ast::value::PropertyValue::Array(
                    values
                        .iter()
                        .map(|value| value.as_property_value().clone())
                        .collect(),
                )))
            }
        }
    }

    pub(in crate::execution::interpreter) async fn lookup_equality_index_set(
        &self,
        property: &str,
        value: &DbPropertyValue,
    ) -> Result<bitmap::Bitmap> {
        let identity = crate::config::split_scoped_secondary_index_property(property)
            .map(|(label, property)| {
                secondary_identity(
                    crate::index_lifecycle::IndexIdentityFamily::SecondaryEquality,
                    crate::index_lifecycle::IndexElementKind::Node,
                    label,
                    property,
                )
            })
            .transpose()?;
        if let Some(active) = self.active_write_tx() {
            return lookup_equality_in_view(self, &active.txn, identity.as_ref(), property, value)
                .await;
        }
        if let Some(view) = self.request_read_view() {
            return lookup_equality_in_view(self, view, identity.as_ref(), property, value).await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        lookup_equality_in_view(
                            self,
                            &LiveView::reader(
                                reader.as_ref(),
                                self.db.reader_storage_compatibility_for_tests(),
                            ),
                            identity.as_ref(),
                            property,
                            value,
                        )
                        .await
                    }
                    HelixStorage::Writer(writer) => {
                        lookup_equality_in_view(
                            self,
                            &LiveView::writer(writer.db()),
                            identity.as_ref(),
                            property,
                            value,
                        )
                        .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "secondary equality lookup escaped its request read view".to_string(),
            )),
        )
    }

    /// Rows of `key` whose property equals any of `values`.
    ///
    /// Indexed values read the Active lane. Null and values no lane can hold
    /// are answered by [`Self::unindexed_label_rows`], under the request's
    /// read budget, and united with them.
    pub(in crate::execution::interpreter) async fn lookup_managed_equality_union(
        &self,
        element_kind: crate::index_lifecycle::IndexElementKind,
        key: &catalog::ScopedPropertyKey,
        values: &[DbPropertyValue],
    ) -> Result<bitmap::Bitmap> {
        use crate::encoding::v2::values::property::equality_index_value as projection;
        let (indexed, unindexed): (Vec<_>, Vec<_>) = values.iter().partition(|value| {
            matches!(
                projection::project_equality_value(value),
                projection::EqualityValueProjection::Indexed(_)
                    | projection::EqualityValueProjection::NonReflexive
            )
        });
        let unindexed_ids = match unindexed.as_slice() {
            [] => None,
            unindexed => Some(
                self.unindexed_label_rows(
                    element_kind,
                    key,
                    |stored| {
                        let stored = stored.unwrap_or(&DbPropertyValue::Null);
                        unindexed.iter().any(|value| stored.eq_value(value))
                    },
                    None,
                )
                .await?,
            ),
        };
        if indexed.is_empty() {
            return unindexed_ids
                .map_or_else(|| bitmap::Bitmap::empty(self.row_memory.as_ref()), Ok);
        }
        // Only a list holding unindexed values is copied.
        let indexed_values;
        let values = if unindexed.is_empty() {
            values
        } else {
            indexed_values = indexed.into_iter().cloned().collect::<Vec<_>>();
            &indexed_values
        };
        let identity = secondary_identity(
            crate::index_lifecycle::IndexIdentityFamily::SecondaryEquality,
            element_kind,
            key.label.as_ref(),
            key.property.as_ref(),
        )?;
        let indexed_ids = async {
            if let Some(active) = self.active_write_tx() {
                return lookup_managed_equalities_in_view(self, &active.txn, &identity, values)
                    .await;
            }
            if let Some(view) = self.request_read_view() {
                return lookup_managed_equalities_in_view(self, view, &identity, values).await;
            }
            outside_request_view!(
                relaxed: {
                    match self.db.storage() {
                        HelixStorage::Reader(reader) => {
                            lookup_managed_equalities_in_view(
                                self,
                                &LiveView::reader(
                                    reader.as_ref(),
                                    self.db.reader_storage_compatibility_for_tests(),
                                ),
                                &identity,
                                values,
                            )
                                .await
                        }
                        HelixStorage::Writer(writer) => {
                            lookup_managed_equalities_in_view(
                                self,
                                &LiveView::writer(writer.db()),
                                &identity,
                                values,
                            )
                                .await
                        }
                    }
                },
                closed: Err(HelixDbError::InvariantViolation(
                    "secondary equality batch escaped its request read view".to_string(),
                )),
            )
        }
        .await?;
        match unindexed_ids {
            Some(unindexed_ids) => indexed_ids.union(unindexed_ids),
            None => Ok(indexed_ids),
        }
    }

    /// Rows of `key.label` whose `key.property` no Active equality entry holds
    /// and whose value (`None` when missing) passes `accept`, narrowed to
    /// `within` when it is given.
    ///
    /// This serves null equality and query values no lane can encode. It reads
    /// the label bitmap and the Active lane, then verifies only the label rows
    /// outside the lane, in record batches, so it never reads a row of another
    /// label. A property with no Active equality generation verifies every
    /// label row. A small `within` is verified directly, without reading the
    /// label or the lane; `accept` must then reject every value a lane holds,
    /// or the caller must unite the result with the lane's rows for the values
    /// it accepts.
    ///
    /// The label and the lane are read concurrently only when the request's
    /// [`super::SharedIndexReads`] have a read free, which this read holds
    /// until it ends; otherwise they are read one after the other.
    pub(in crate::execution::interpreter) async fn unindexed_label_rows(
        &self,
        element_kind: crate::index_lifecycle::IndexElementKind,
        key: &catalog::ScopedPropertyKey,
        accept: impl Fn(Option<&DbPropertyValue>) -> bool,
        within: Option<&roaring::RoaringTreemap>,
    ) -> Result<bitmap::Bitmap> {
        let identity = secondary_identity(
            crate::index_lifecycle::IndexIdentityFamily::SecondaryEquality,
            element_kind,
            key.label.as_ref(),
            key.property.as_ref(),
        )?;
        let label = crate::index_lifecycle::secondary::UnindexedLabel {
            scope: self.tenant_scope,
            kind: element_kind,
            label: key.label.as_ref(),
            property: key.property.as_ref(),
        };
        if let Some(active) = self.active_write_tx() {
            return unindexed_label_rows_in_view(
                self,
                &active.txn,
                &identity,
                label,
                accept,
                within,
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            return unindexed_label_rows_in_view(self, view, &identity, label, accept, within)
                .await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        unindexed_label_rows_in_view(
                            self,
                            &LiveView::reader(
                                reader.as_ref(),
                                self.db.reader_storage_compatibility_for_tests(),
                            ),
                            &identity,
                            label,
                            accept,
                            within,
                        )
                        .await
                    }
                    HelixStorage::Writer(writer) => {
                        unindexed_label_rows_in_view(
                            self,
                            &LiveView::writer(writer.db()),
                            &identity,
                            label,
                            accept,
                            within,
                        )
                        .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "unindexed label rows escaped their request read view".to_string(),
            )),
        )
    }

    /// Rows of `key.label` whose `key.property` is missing or null, narrowed
    /// to `within` when it is given; see [`Self::unindexed_label_rows`].
    pub(in crate::execution::interpreter) async fn null_equality_rows(
        &self,
        element_kind: crate::index_lifecycle::IndexElementKind,
        key: &catalog::ScopedPropertyKey,
        within: Option<&roaring::RoaringTreemap>,
    ) -> Result<bitmap::Bitmap> {
        self.unindexed_label_rows(
            element_kind,
            key,
            |value| value.is_none_or(|value| matches!(value, DbPropertyValue::Null)),
            within,
        )
        .await
    }

    /// Execute a planner-selected literal bitmap batch without key folding.
    pub(in crate::execution::interpreter) async fn lookup_managed_equality_literal_batch(
        &self,
        element_kind: crate::index_lifecycle::IndexElementKind,
        key: &catalog::ScopedPropertyKey,
        values: &[DbPropertyValue],
    ) -> Result<bitmap::Bitmap> {
        self.lookup_managed_equality_batch(element_kind, key, values, false)
            .await
    }

    pub(in crate::execution::interpreter) async fn lookup_managed_equality_batch(
        &self,
        element_kind: crate::index_lifecycle::IndexElementKind,
        key: &catalog::ScopedPropertyKey,
        values: &[DbPropertyValue],
        unique: bool,
    ) -> Result<bitmap::Bitmap> {
        let identity = match secondary_identity(
            crate::index_lifecycle::IndexIdentityFamily::SecondaryEquality,
            element_kind,
            key.label.as_ref(),
            key.property.as_ref(),
        ) {
            Ok(identity) => identity,
            Err(error) => return Err(error),
        };
        if let Some(active) = self.active_write_tx() {
            let Some(handle) = active.index_context.active_handle(&identity) else {
                return Err(secondary_catalog_unavailable());
            };
            return lookup_managed_active_literal_batch(
                self.row_memory.as_ref(),
                &active.txn,
                handle,
                values,
                unique,
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            if let Some(catalog) = self.request_read_index_catalog() {
                let Some(handle) = catalog.handle(&identity) else {
                    return Err(secondary_catalog_unavailable());
                };
                return lookup_managed_active_literal_batch(
                    self.row_memory.as_ref(),
                    view,
                    handle,
                    values,
                    unique,
                )
                .await;
            }
            crate::index_lifecycle::secondary::record_equality_point_read();
            let Some(record) = crate::index_lifecycle::repository::load_index_record(
                view,
                self.tenant_scope,
                &identity,
            )
            .await?
            else {
                return Err(secondary_catalog_unavailable());
            };
            let Some(handle) = crate::index_lifecycle::ActiveIndexHandle::try_from_record(
                self.tenant_scope,
                &record,
            ) else {
                return Err(secondary_catalog_unavailable());
            };
            return lookup_managed_active_literal_batch(
                self.row_memory.as_ref(),
                view,
                &handle,
                values,
                unique,
            )
            .await;
        }
        Err(HelixDbError::InvariantViolation(
            "literal secondary equality batch escaped its request read view".to_string(),
        ))
    }

    /// Execute one exact equality point primitive with a required uniqueness lane.
    pub(in crate::execution::interpreter) async fn lookup_managed_equality_point_exact(
        &self,
        element_kind: crate::index_lifecycle::IndexElementKind,
        key: &catalog::ScopedPropertyKey,
        value: &DbPropertyValue,
        unique: bool,
    ) -> Result<bitmap::Bitmap> {
        let identity = match secondary_identity(
            crate::index_lifecycle::IndexIdentityFamily::SecondaryEquality,
            element_kind,
            key.label.as_ref(),
            key.property.as_ref(),
        ) {
            Ok(identity) => identity,
            Err(error) => return Err(error),
        };
        if let Some(active) = self.active_write_tx() {
            let Some(handle) = active.index_context.active_handle(&identity) else {
                return Err(secondary_catalog_unavailable());
            };
            return lookup_managed_active_point_exact(
                self.row_memory.as_ref(),
                &active.txn,
                handle,
                value,
                unique,
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            if let Some(catalog) = self.request_read_index_catalog() {
                let Some(handle) = catalog.handle(&identity) else {
                    return Err(secondary_catalog_unavailable());
                };
                return lookup_managed_active_point_exact(
                    self.row_memory.as_ref(),
                    view,
                    handle,
                    value,
                    unique,
                )
                .await;
            }
            crate::index_lifecycle::secondary::record_equality_point_read();
            let Some(record) = crate::index_lifecycle::repository::load_index_record(
                view,
                self.tenant_scope,
                &identity,
            )
            .await?
            else {
                return Err(secondary_catalog_unavailable());
            };
            let Some(handle) = crate::index_lifecycle::ActiveIndexHandle::try_from_record(
                self.tenant_scope,
                &record,
            ) else {
                return Err(secondary_catalog_unavailable());
            };
            return lookup_managed_active_point_exact(
                self.row_memory.as_ref(),
                view,
                &handle,
                value,
                unique,
            )
            .await;
        }
        Err(HelixDbError::InvariantViolation(
            "exact secondary equality point read escaped its request read view".to_string(),
        ))
    }

    pub(in crate::execution::interpreter) async fn lookup_global_edge_label_index(
        &self,
        label: &str,
    ) -> Result<bitmap::Bitmap> {
        if let Some(active) = self.active_write_tx() {
            return crate::search::lookup_global_edge_label_index_admitted(
                &active.txn,
                label,
                self.tenant_scope,
                self.row_memory.as_ref(),
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            return crate::search::lookup_global_edge_label_index_admitted(
                view,
                label,
                self.tenant_scope,
                self.row_memory.as_ref(),
            )
            .await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        crate::search::lookup_global_edge_label_index_admitted(
                            &LiveView::reader(
                                reader.as_ref(),
                                self.db.reader_storage_compatibility_for_tests(),
                            ),
                            label,
                            self.tenant_scope,
                            self.row_memory.as_ref(),
                        )
                        .await
                    }
                    HelixStorage::Writer(writer) => {
                        crate::search::lookup_global_edge_label_index_admitted(
                            &LiveView::writer(writer.db()),
                            label,
                            self.tenant_scope,
                            self.row_memory.as_ref(),
                        )
                        .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "global edge label lookup escaped its request read view".to_string(),
            )),
        )
    }

    /// Where the store this request reads files its label rows, as
    /// [`Self::lookup_neighbors_by_label`] reads them.
    pub(in crate::execution::interpreter) fn label_row_layout(
        &self,
    ) -> Result<crate::index_lifecycle::repository::LabelRowLayout> {
        match (self.active_write_tx(), self.request_read_view()) {
            (Some(active), _) => Ok(active.txn.compatibility().label_rows()),
            (None, Some(view)) => Ok(view.compatibility().label_rows()),
            (None, None) => outside_request_view!(
                relaxed: {
                    Ok(match self.db.storage() {
                        HelixStorage::Reader(_) => {
                            self.db.reader_storage_compatibility_for_tests().label_rows()
                        }
                        HelixStorage::Writer(writer) => {
                            LiveView::writer(writer.db())
                                .compatibility()
                                .label_rows()
                        }
                    })
                },
                closed: Err(HelixDbError::InvariantViolation(
                    "label row layout escaped its request read view".to_string(),
                )),
            ),
        }
    }

    /// Opposite endpoints of `node_id`'s `label` edges in `direction`.
    pub(in crate::execution::interpreter) async fn lookup_neighbors_by_label(
        &self,
        direction: crate::encoding::indexes::EdgeDirection,
        node_id: u64,
        label: &str,
    ) -> Result<bitmap::Bitmap> {
        if let Some(active) = self.active_write_tx() {
            return crate::search::lookup_neighbors_by_label_admitted(
                &active.txn,
                direction,
                node_id,
                label,
                self.tenant_scope,
                self.row_memory.as_ref(),
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            return crate::search::lookup_neighbors_by_label_admitted(
                view,
                direction,
                node_id,
                label,
                self.tenant_scope,
                self.row_memory.as_ref(),
            )
            .await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        crate::search::lookup_neighbors_by_label_admitted(
                            &LiveView::reader(
                                reader.as_ref(),
                                self.db.reader_storage_compatibility_for_tests(),
                            ),
                            direction,
                            node_id,
                            label,
                            self.tenant_scope,
                            self.row_memory.as_ref(),
                        )
                        .await
                    }
                    HelixStorage::Writer(writer) => {
                        crate::search::lookup_neighbors_by_label_admitted(
                            &LiveView::writer(writer.db()),
                            direction,
                            node_id,
                            label,
                            self.tenant_scope,
                            self.row_memory.as_ref(),
                        )
                        .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "neighbor label lookup escaped its request read view".to_string(),
            )),
        )
    }

    pub(super) async fn lookup_edge_pair_index(
        &self,
        from: u64,
        to: u64,
    ) -> Result<bitmap::Bitmap> {
        if let Some(active) = self.active_write_tx() {
            return crate::search::lookup_edge_pair_index_admitted(
                &active.txn,
                from,
                to,
                self.tenant_scope,
                self.row_memory.as_ref(),
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            return crate::search::lookup_edge_pair_index_admitted(
                view,
                from,
                to,
                self.tenant_scope,
                self.row_memory.as_ref(),
            )
            .await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        crate::search::lookup_edge_pair_index_admitted(
                            reader.as_ref(),
                            from,
                            to,
                            self.tenant_scope,
                            self.row_memory.as_ref(),
                        )
                        .await
                    }
                    HelixStorage::Writer(writer) => {
                        crate::search::lookup_edge_pair_index_admitted(
                            writer.db(),
                            from,
                            to,
                            self.tenant_scope,
                            self.row_memory.as_ref(),
                        )
                        .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "edge pair lookup escaped its request read view".to_string(),
            )),
        )
    }

    pub(in crate::execution::interpreter) async fn get_edge_endpoints(
        &self,
        edge_id: u64,
    ) -> Result<Option<(u64, u64)>> {
        #[cfg(test)]
        self.record_endpoint_get();
        if let Some(active) = self.active_write_tx() {
            return crate::search::get_edge_endpoints_scoped(
                &active.txn,
                edge_id,
                self.tenant_scope,
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            return crate::search::get_edge_endpoints_scoped(view, edge_id, self.tenant_scope)
                .await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        crate::search::get_edge_endpoints_scoped(
                            reader.as_ref(),
                            edge_id,
                            self.tenant_scope,
                        )
                        .await
                    }
                    HelixStorage::Writer(writer) => {
                        crate::search::get_edge_endpoints_scoped(
                            writer.db(),
                            edge_id,
                            self.tenant_scope,
                        )
                        .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "edge endpoint lookup escaped its request read view".to_string(),
            )),
        )
    }
}

/// Constructs the canonical V2 identity corresponding to one planner key.
fn secondary_identity(
    family: crate::index_lifecycle::IndexIdentityFamily,
    element_kind: crate::index_lifecycle::IndexElementKind,
    label: &str,
    property: &str,
) -> Result<crate::index_lifecycle::IndexIdentity> {
    Ok(crate::index_lifecycle::IndexIdentity::new(
        family,
        element_kind,
        crate::index_lifecycle::IndexComponent::try_new("label", label)?,
        crate::index_lifecycle::IndexComponent::try_new("property", property)?,
    ))
}

/// Resolves built-in label rows or one exact managed dynamic equality identity.
async fn lookup_equality_in_view(
    context: &ExecutionContext<'_>,
    view: &impl LayoutView,
    identity: Option<&crate::index_lifecycle::IndexIdentity>,
    property: &str,
    value: &DbPropertyValue,
) -> Result<bitmap::Bitmap> {
    if let Some(identity) = identity {
        return lookup_managed_equality_in_view(context, view, identity, value).await;
    }
    if property != "$label" {
        return Err(HelixDbError::IndexLifecycleUnavailable {
            family: crate::error::IndexFamily::Secondary,
            reason: crate::error::IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
        });
    }
    let Some(value) = value.as_str() else {
        return bitmap::Bitmap::empty(context.row_memory.as_ref());
    };
    crate::search::lookup_node_label_index_admitted(
        view,
        value,
        context.tenant_scope,
        context.row_memory.as_ref(),
    )
    .await
}

/// Resolves one request-authorized equality generation and reads its physical row.
async fn lookup_managed_equality_in_view(
    context: &ExecutionContext<'_>,
    view: &impl LayoutView,
    identity: &crate::index_lifecycle::IndexIdentity,
    value: &DbPropertyValue,
) -> Result<bitmap::Bitmap> {
    lookup_managed_equalities_in_view(context, view, identity, core::slice::from_ref(value)).await
}

async fn lookup_managed_equalities_in_view(
    context: &ExecutionContext<'_>,
    view: &impl LayoutView,
    identity: &crate::index_lifecycle::IndexIdentity,
    values: &[DbPropertyValue],
) -> Result<bitmap::Bitmap> {
    if let Some(active_write) = context.active_write_tx() {
        let Some(active) = active_write.index_context.active_handle(identity) else {
            return Err(HelixDbError::IndexLifecycleUnavailable {
                family: crate::error::IndexFamily::Secondary,
                reason: crate::error::IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
            });
        };
        return lookup_managed_active_equalities_in_view(context, view, active, values).await;
    }

    if let Some(catalog) = context.request_read_index_catalog() {
        let Some(active) = catalog.handle(identity) else {
            return Err(HelixDbError::IndexLifecycleUnavailable {
                family: crate::error::IndexFamily::Secondary,
                reason: crate::error::IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
            });
        };
        return lookup_managed_active_equalities_in_view(context, view, active, values).await;
    }

    crate::index_lifecycle::secondary::record_equality_point_read();
    let Some(record) = crate::index_lifecycle::repository::load_index_record(
        view.reads(),
        context.tenant_scope,
        identity,
    )
    .await?
    else {
        return Err(HelixDbError::IndexLifecycleUnavailable {
            family: crate::error::IndexFamily::Secondary,
            reason: crate::error::IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
        });
    };
    let Some(active) =
        crate::index_lifecycle::ActiveIndexHandle::try_from_record(context.tenant_scope, &record)
    else {
        return Err(HelixDbError::IndexLifecycleUnavailable {
            family: crate::error::IndexFamily::Secondary,
            reason: crate::error::IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
        });
    };
    lookup_managed_active_equalities_in_view(context, view, &active, values).await
}

/// Resolves the request's Active equality generation for `identity`, when
/// there is one, and returns the verified label rows outside its lane.
async fn unindexed_label_rows_in_view(
    context: &ExecutionContext<'_>,
    view: &impl LayoutView,
    identity: &crate::index_lifecycle::IndexIdentity,
    label: crate::index_lifecycle::secondary::UnindexedLabel<'_>,
    accept: impl Fn(Option<&DbPropertyValue>) -> bool,
    within: Option<&roaring::RoaringTreemap>,
) -> Result<bitmap::Bitmap> {
    let loaded;
    let handle = if let Some(active_write) = context.active_write_tx() {
        active_write.index_context.active_handle(identity)
    } else if let Some(catalog) = context.request_read_index_catalog() {
        catalog.handle(identity)
    } else {
        crate::index_lifecycle::secondary::record_equality_point_read();
        loaded = crate::index_lifecycle::repository::load_index_record(
            view.reads(),
            context.tenant_scope,
            identity,
        )
        .await?
        .and_then(|record| {
            crate::index_lifecycle::ActiveIndexHandle::try_from_record(
                context.tenant_scope,
                &record,
            )
        });
        loaded.as_ref()
    };
    let deadline = || context.check_execution_deadline();
    let extra = context.shared_index_reads.take(1);
    let candidates = crate::index_lifecycle::secondary::unindexed_label_rows(
        view.reads(),
        label,
        view.compatibility(),
        handle,
        within,
        match extra.taken {
            0 => crate::index_lifecycle::secondary::LabelLaneReads::Sequential,
            _ => crate::index_lifecycle::secondary::LabelLaneReads::Concurrent,
        },
        &deadline,
    )
    .await?;
    drop(extra);
    crate::index_lifecycle::secondary::verified_unindexed_rows(
        view.reads(),
        label,
        candidates,
        accept,
        &deadline,
        context.row_memory.as_ref(),
    )
    .await
}

async fn lookup_managed_active_equalities_in_view(
    context: &ExecutionContext<'_>,
    view: &impl LayoutView,
    active: &crate::index_lifecycle::ActiveIndexHandle,
    values: &[DbPropertyValue],
) -> Result<bitmap::Bitmap> {
    if !matches!(
        active,
        crate::index_lifecycle::ActiveIndexHandle::Secondary { .. }
    ) {
        return Err(HelixDbError::IndexCatalogCorruption(
            "secondary equality identity resolved another Active family".to_string(),
        ));
    }
    crate::index_lifecycle::secondary::lookup_active_equality_generations_admitted(
        view.reads(),
        active,
        values,
        view.compatibility(),
        context.row_memory.as_ref(),
        &|| context.check_execution_deadline(),
    )
    .await
}

async fn lookup_managed_active_literal_batch(
    budget: Option<&query_resources::Budget>,
    view: &impl LayoutView,
    active: &crate::index_lifecycle::ActiveIndexHandle,
    values: &[DbPropertyValue],
    unique: bool,
) -> Result<bitmap::Bitmap> {
    if unique {
        return Box::pin(
            crate::index_lifecycle::secondary::lookup_active_unique_equality_batch_admitted(
                view.reads(),
                active,
                values,
                budget,
            ),
        )
        .await;
    }
    crate::index_lifecycle::secondary::lookup_active_equality_batch_admitted(
        view.reads(),
        active,
        values,
        view.compatibility(),
        budget,
    )
    .await
}

async fn lookup_managed_active_point_exact(
    budget: Option<&query_resources::Budget>,
    view: &impl LayoutView,
    active: &crate::index_lifecycle::ActiveIndexHandle,
    value: &DbPropertyValue,
    unique: bool,
) -> Result<bitmap::Bitmap> {
    let Some(definition) = active.secondary_definition() else {
        return Err(HelixDbError::IndexCatalogCorruption(
            "exact equality point resolved another Active family".to_string(),
        ));
    };
    let lane_matches = match definition {
        crate::index_lifecycle::ValidatedSecondaryIndexDefinition::NodeEquality {
            unique: actual,
            ..
        }
        | crate::index_lifecycle::ValidatedSecondaryIndexDefinition::EdgeEquality {
            unique: actual,
            ..
        } => *actual == unique,
        crate::index_lifecycle::ValidatedSecondaryIndexDefinition::NodeRange { .. }
        | crate::index_lifecycle::ValidatedSecondaryIndexDefinition::EdgeRange { .. } => false,
    };
    if !lane_matches {
        return Err(HelixDbError::IndexCatalogCorruption(
            "planner equality uniqueness disagrees with its Active secondary definition"
                .to_string(),
        ));
    }
    crate::index_lifecycle::secondary::lookup_active_equality_point_admitted(
        view.reads(),
        active,
        value,
        view.compatibility(),
        budget,
    )
    .await
}

fn secondary_catalog_unavailable() -> HelixDbError {
    HelixDbError::IndexLifecycleUnavailable {
        family: crate::error::IndexFamily::Secondary,
        reason: crate::error::IndexLifecycleUnavailableReason::CanonicalStateUnavailable,
    }
}

#[cfg(test)]
mod tests;
