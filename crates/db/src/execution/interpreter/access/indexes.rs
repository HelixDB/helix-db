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
use crate::HelixStorage;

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
                            &crate::index_lifecycle::repository::LiveView::reader(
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
                            &crate::index_lifecycle::repository::LiveView::writer(writer.db()),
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
                                &crate::index_lifecycle::repository::LiveView::reader(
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
                                &crate::index_lifecycle::repository::LiveView::writer(writer.db()),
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
    /// [`crate::query_resources::shared_reads::SharedIndexReads`] have a read
    /// free, which this read holds until it ends; otherwise they are read one
    /// after the other.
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
                            &crate::index_lifecycle::repository::LiveView::reader(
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
                            &crate::index_lifecycle::repository::LiveView::writer(writer.db()),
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

    /// Whether `key`'s equality index has an Active generation in the view
    /// this request reads: its write transaction's catalog, its prepared
    /// catalog, or else the index record read from its view. Writes and
    /// backfill reject a value the index cannot encode, so then no row of the
    /// label holds one. Outside a request view it answers `false`.
    pub(in crate::execution::interpreter) async fn equality_index_is_active(
        &self,
        element_kind: crate::index_lifecycle::IndexElementKind,
        key: &catalog::ScopedPropertyKey,
    ) -> Result<bool> {
        let identity = secondary_identity(
            crate::index_lifecycle::IndexIdentityFamily::SecondaryEquality,
            element_kind,
            key.label.as_ref(),
            key.property.as_ref(),
        )?;
        Ok(
            match (
                self.active_write_tx(),
                self.request_read_index_catalog(),
                self.request_read_view(),
            ) {
                (Some(active), _, _) => active.index_context.active_handle(&identity).is_some(),
                (None, Some(catalog), _) => catalog.handle(&identity).is_some(),
                (None, None, Some(view)) => {
                    crate::index_lifecycle::secondary::record_equality_point_read();
                    crate::index_lifecycle::repository::load_index_record(
                        view.reads(),
                        self.tenant_scope,
                        &identity,
                    )
                    .await?
                    .and_then(|record| {
                        crate::index_lifecycle::ActiveIndexHandle::try_from_record(
                            self.tenant_scope,
                            &record,
                        )
                    })
                    .is_some()
                }
                (None, None, None) => false,
            },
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
                            &crate::index_lifecycle::repository::LiveView::reader(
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
                            &crate::index_lifecycle::repository::LiveView::writer(writer.db()),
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

    #[cfg(test)]
    pub(super) async fn lookup_global_edge_equality_index(
        &self,
        property: &str,
        value: &DbPropertyValue,
    ) -> Result<bitmap::Bitmap> {
        let identity = crate::config::split_scoped_secondary_index_property(property)
            .map(|(label, property)| {
                secondary_identity(
                    crate::index_lifecycle::IndexIdentityFamily::SecondaryEquality,
                    crate::index_lifecycle::IndexElementKind::Edge,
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
                            &crate::index_lifecycle::repository::LiveView::reader(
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
                            &crate::index_lifecycle::repository::LiveView::writer(writer.db()),
                            identity.as_ref(),
                            property,
                            value,
                        )
                        .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "edge secondary equality lookup escaped its request read view".to_string(),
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
                            crate::index_lifecycle::repository::LiveView::writer(writer.db())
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
                            &crate::index_lifecycle::repository::LiveView::reader(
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
                            &crate::index_lifecycle::repository::LiveView::writer(writer.db()),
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
        #[cfg(test)]
        self.pull_work
            .pair_reads
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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
pub(super) fn scoped_property_key(key: &catalog::ScopedPropertyKey) -> String {
    crate::config::scoped_secondary_index_property(key.label.as_ref(), key.property.as_ref())
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::super::test_support;
    use super::*;
    use helix_ast::query::QueryValue;
    use helix_ast::value::PropertyValue;
    use helix_planner::context;

    fn name(value: &str) -> ir::NonEmptyString {
        test_support::name(value)
    }

    fn active_handle(
        definition: crate::index_lifecycle::ValidatedDynamicIndexDefinition,
        physical: crate::index_lifecycle::PhysicalGeneration,
    ) -> crate::index_lifecycle::ActiveIndexHandle {
        let building = crate::index_lifecycle::IndexRecordV2::building(
            crate::index_lifecycle::IndexId::initial(),
            definition,
            crate::index_lifecycle::IndexRevision::initial(),
            physical,
            crate::index_lifecycle::IndexOperationId::new_v4(),
        )
        .expect("exact dispatch fixture starts building");
        let active = building
            .transition(crate::index_lifecycle::IndexStateTransition::Activate)
            .expect("exact dispatch fixture activates");
        crate::index_lifecycle::ActiveIndexHandle::try_from_record(
            crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
            &active,
        )
        .expect("active fixture projects one authorized handle")
    }

    fn secondary_handle(
        definition: crate::config::SecondaryIndexDefinition,
    ) -> crate::index_lifecycle::ActiveIndexHandle {
        active_handle(
            crate::index_lifecycle::ValidatedDynamicIndexDefinition::try_from(definition)
                .expect("secondary dispatch fixture validates"),
            crate::index_lifecycle::PhysicalGeneration::Secondary {
                generation: crate::index_lifecycle::IndexGenerationId::initial(),
            },
        )
    }

    #[cfg_attr(test, tokio::test)]
    async fn index_value_converts_literals_and_runtime_parameters() {
        let db = test_support::open_db("access-index-value-conversion").await;
        let static_param = name("static_age");
        let dynamic_param = name("dynamic_name");
        let ctx = ExecutionContext::new(
            &db,
            context::ParamBindings::default()
                .with_value(static_param.clone(), PropertyValue::I64(42))
                .with_query_value(
                    dynamic_param.clone(),
                    QueryValue::String("alice".to_string()),
                ),
        );
        let literal = ir::IndexValue::Literal(
            ir::SecondaryIndexLiteral::new(PropertyValue::from("active"))
                .expect("literal is secondary-index compatible"),
        );

        assert_eq!(
            ctx.index_value(&literal).expect("literal converts"),
            DbPropertyValue::String("active".to_string())
        );
        assert_eq!(
            ctx.index_value(&ir::IndexValue::Param(static_param))
                .expect("static parameter converts"),
            DbPropertyValue::I64(42)
        );
        assert_eq!(
            ctx.index_value(&ir::IndexValue::Param(dynamic_param))
                .expect("dynamic parameter converts"),
            DbPropertyValue::String("alice".to_string())
        );
    }

    #[cfg_attr(test, tokio::test)]
    async fn index_value_rejects_missing_parameters() {
        let db = test_support::open_db("access-index-value-missing-param").await;
        let ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        let err = ctx
            .index_value(&ir::IndexValue::Param(name("missing")))
            .expect_err("missing parameter should fail");

        assert!(err.to_string().contains("parameter `missing` is not bound"));
    }

    #[cfg_attr(test, test)]
    fn scoped_property_key_uses_internal_secondary_index_scope() {
        let key = catalog::ScopedPropertyKey::try_new("User", "email")
            .expect("valid scoped property key");

        assert_eq!(
            scoped_property_key(&key),
            crate::config::scoped_secondary_index_property("User", "email")
        );
    }

    #[cfg(test)]
    #[tokio::test]
    async fn direct_storage_dispatches_all_index_lookup_contracts() {
        let config = test_support::in_memory_config("access-reader-index-lookups")
            .with_equality_index("User", "status")
            .with_edge_equality_index("FOLLOWS", "status");
        let writer = test_support::open_db_with_config(config.clone()).await;
        let alice = test_support::add_node_with_properties(
            &writer,
            "User",
            vec![("status", PropertyValue::from("active"))],
        )
        .await;
        let bob = test_support::add_user(&writer, "bob").await;
        let edge = test_support::add_edge_with_properties(
            &writer,
            alice,
            bob,
            "FOLLOWS",
            vec![("status", PropertyValue::from("active"))],
        )
        .await;
        let mut writer_context = ExecutionContext::new(&writer, context::ParamBindings::default());
        assert_eq!(
            writer_context
                .lookup_global_edge_equality_index(
                    &crate::config::scoped_secondary_index_property("FOLLOWS", "status"),
                    &DbPropertyValue::String("active".to_string()),
                )
                .await
                .expect("writer edge equality lookup succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![edge]
        );
        // Direct writer reads obey the same ownership contract as snapshot
        // reads: reject before decoding, then retain the charge through iteration.
        for limit in [1, 1_000_000] {
            let budget = query_resources::Budget::new(limit);
            writer_context.row_memory = Some(budget.clone());
            let result = writer_context.lookup_edge_pair_index(alice, bob).await;
            assert_eq!(budget.reads().point_gets, 1);
            if limit == 1 {
                assert!(matches!(
                    result,
                    Err(HelixDbError::QueryMemoryLimitExceeded)
                ));
            } else {
                let ids = result.unwrap();
                assert!(budget.available() < limit);
                assert_eq!(ids.into_iter().collect::<Vec<_>>(), vec![edge]);
                assert!(writer_context
                    .lookup_equality_index_set("$label", &DbPropertyValue::Null)
                    .await
                    .unwrap()
                    .is_empty());
                assert!(matches!(
                    writer_context
                        .lookup_equality_index_set("unscoped", &DbPropertyValue::Null)
                        .await,
                    Err(HelixDbError::IndexLifecycleUnavailable { .. })
                ));
            }
            assert_eq!(budget.available(), limit);
        }
        drop(writer);
        let reader = test_support::open_reader_with_config(config).await;
        let context = ExecutionContext::new(&reader, context::ParamBindings::default());

        assert_eq!(
            context
                .lookup_equality_index_set(
                    &crate::config::scoped_secondary_index_property("User", "status"),
                    &DbPropertyValue::String("active".to_string()),
                )
                .await
                .expect("reader node equality lookup succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![alice]
        );
        assert_eq!(
            context
                .lookup_global_edge_label_index("FOLLOWS")
                .await
                .expect("reader global edge label lookup succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![edge]
        );
        assert_eq!(
            context
                .lookup_global_edge_equality_index(
                    &crate::config::scoped_secondary_index_property("FOLLOWS", "status"),
                    &DbPropertyValue::String("active".to_string()),
                )
                .await
                .expect("reader global edge equality lookup succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![edge]
        );
        assert_eq!(
            context
                .lookup_neighbors_by_label(
                    crate::encoding::indexes::EdgeDirection::Out,
                    alice,
                    "FOLLOWS"
                )
                .await
                .expect("reader out-neighbor lookup succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![bob]
        );
        assert_eq!(
            context
                .lookup_neighbors_by_label(
                    crate::encoding::indexes::EdgeDirection::In,
                    bob,
                    "FOLLOWS"
                )
                .await
                .expect("reader in-neighbor lookup succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![alice]
        );
        assert_eq!(
            context
                .lookup_edge_pair_index(alice, bob)
                .await
                .expect("reader edge-pair lookup succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![edge]
        );
        assert_eq!(
            context
                .get_edge_endpoints(edge)
                .await
                .expect("reader endpoint lookup succeeds"),
            Some((alice, bob))
        );
    }

    #[cfg_attr(test, tokio::test)]
    async fn exact_equality_dispatch_rejects_every_wrong_catalog_lane() {
        use crate::encoding::v2::keys::scope::DataScope;

        let db = test_support::open_db("access-exact-equality-lanes").await;
        let value = DbPropertyValue::String("active".to_string());
        let batch_values = [
            value.clone(),
            DbPropertyValue::String("missing".to_string()),
        ];
        let oversized_key = catalog::ScopedPropertyKey::try_new(
            "x".repeat(crate::index_lifecycle::INDEX_COMPONENT_MAX_LEN + 1),
            "status",
        )
        .expect("planner key validates non-empty components");
        let context = ExecutionContext::new(&db, context::ParamBindings::default());
        assert!(context
            .lookup_managed_equality_literal_batch(
                crate::index_lifecycle::IndexElementKind::Node,
                &oversized_key,
                &batch_values,
            )
            .await
            .is_err());
        assert!(context
            .lookup_managed_equality_point_exact(
                crate::index_lifecycle::IndexElementKind::Node,
                &oversized_key,
                &value,
                false,
            )
            .await
            .is_err());

        let node_unique = secondary_handle(
            crate::config::SecondaryIndexDefinition::node_unique_equality("User", "status")
                .expect("node unique definition validates"),
        );
        assert!(lookup_managed_active_point_exact(
            None,
            &crate::index_lifecycle::repository::LiveView::writer(db.inner_db().as_ref()),
            &node_unique,
            &value,
            true,
        )
        .await
        .expect("matching unique lane reads literally")
        .is_empty());
        assert!(lookup_managed_active_point_exact(
            None,
            &crate::index_lifecycle::repository::LiveView::writer(db.inner_db().as_ref()),
            &node_unique,
            &value,
            false,
        )
        .await
        .is_err());

        let edge_equality = secondary_handle(
            crate::config::SecondaryIndexDefinition::edge_equality("FOLLOWS", "status")
                .expect("edge equality definition validates"),
        );
        assert!(lookup_managed_active_point_exact(
            None,
            &crate::index_lifecycle::repository::LiveView::writer(db.inner_db().as_ref()),
            &edge_equality,
            &value,
            false,
        )
        .await
        .expect("edge equality uses its non-unique lane")
        .is_empty());
        assert!(lookup_managed_active_point_exact(
            None,
            &crate::index_lifecycle::repository::LiveView::writer(db.inner_db().as_ref()),
            &edge_equality,
            &value,
            true,
        )
        .await
        .is_err());

        let edge_unique = secondary_handle(
            crate::config::SecondaryIndexDefinition::edge_unique_equality("FOLLOWS", "status")
                .expect("edge unique definition validates"),
        );
        assert!(lookup_managed_active_point_exact(
            None,
            &crate::index_lifecycle::repository::LiveView::writer(db.inner_db().as_ref()),
            &edge_unique,
            &value,
            true,
        )
        .await
        .expect("matching unique edge lane reads literally")
        .is_empty());
        assert!(lookup_managed_active_point_exact(
            None,
            &crate::index_lifecycle::repository::LiveView::writer(db.inner_db().as_ref()),
            &edge_unique,
            &value,
            false,
        )
        .await
        .is_err());

        for range in [
            crate::config::SecondaryIndexDefinition::node_range("User", "status")
                .expect("node range definition validates"),
            crate::config::SecondaryIndexDefinition::edge_range("FOLLOWS", "status")
                .expect("edge range definition validates"),
        ] {
            assert!(lookup_managed_active_point_exact(
                None,
                &crate::index_lifecycle::repository::LiveView::writer(db.inner_db().as_ref()),
                &secondary_handle(range),
                &value,
                false,
            )
            .await
            .is_err());
        }

        let vector_definition =
            crate::index_lifecycle::ValidatedVectorIndexDefinition::try_from_runtime(
                &crate::config::VectorIndexDefinition::new_node(
                    "User",
                    "embedding",
                    2,
                    crate::search::vector::VectorDistanceMetric::Cosine,
                )
                .expect("vector definition validates"),
            )
            .expect("runtime vector definition enters V2");
        let vector_descriptor =
            crate::index_lifecycle::VectorGenerationDescriptor::for_definition(&vector_definition);
        let vector_handle = active_handle(
            crate::index_lifecycle::ValidatedDynamicIndexDefinition::Vector(vector_definition),
            crate::index_lifecycle::PhysicalGeneration::Vector {
                generation: crate::index_lifecycle::IndexGenerationId::initial(),
                layout: crate::index_lifecycle::VectorPhysicalLayout::Unpartitioned {
                    physical_index_id: crate::index_lifecycle::VectorPhysicalIndexId::initial(),
                },
                descriptor: vector_descriptor,
            },
        );
        assert!(lookup_managed_active_point_exact(
            None,
            &crate::index_lifecycle::repository::LiveView::writer(db.inner_db().as_ref()),
            &vector_handle,
            &value,
            false,
        )
        .await
        .is_err());

        let prepared_db = test_support::open_db_with_config(
            test_support::in_memory_config("access-prepared-exact-equality")
                .with_equality_index("User", "status"),
        )
        .await;
        let alice = test_support::add_node_with_properties(
            &prepared_db,
            "User",
            vec![("status", PropertyValue::from("active"))],
        )
        .await;
        let prepared = prepared_db
            .planner_context_scoped_prepared(
                context::ParamBindings::default(),
                DataScope::LegacyUnscoped,
            )
            .await
            .expect("prepared request captures its exact catalog");
        let mut prepared_context = ExecutionContext::new_scoped_controlled_with_catalog_freshness(
            &prepared_db,
            context::ParamBindings::default(),
            DataScope::LegacyUnscoped,
            crate::execution_control::ExecutionControl::unlimited(),
            super::super::super::runtime_context::PendingCatalogFreshness::Prepared(
                prepared.into_catalog_proof(),
            ),
        );
        prepared_context
            .enable_request_read_view()
            .await
            .expect("prepared read view opens");
        let node_key = catalog::ScopedPropertyKey::try_new("User", "status").unwrap();
        let missing_key = catalog::ScopedPropertyKey::try_new("Missing", "status").unwrap();
        assert_eq!(
            prepared_context
                .lookup_managed_equality_literal_batch(
                    crate::index_lifecycle::IndexElementKind::Node,
                    &node_key,
                    &batch_values,
                )
                .await
                .expect("prepared catalog literal batch succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![alice]
        );
        assert!(prepared_context
            .lookup_managed_equality_literal_batch(
                crate::index_lifecycle::IndexElementKind::Node,
                &missing_key,
                &batch_values,
            )
            .await
            .is_err());
        assert!(prepared_context
            .lookup_managed_equality_point_exact(
                crate::index_lifecycle::IndexElementKind::Node,
                &missing_key,
                &value,
                false,
            )
            .await
            .is_err());
        // Dynamic membership uses the same captured Active catalog as exact
        // literal access, including rejection of identities outside that view.
        let budget = query_resources::Budget::new(1024 * 1024);
        prepared_context.row_memory = Some(budget.clone());
        let ids = prepared_context
            .lookup_managed_equality_union(
                crate::index_lifecycle::IndexElementKind::Node,
                &node_key,
                &batch_values,
            )
            .await
            .unwrap();
        let retained = budget.available();
        assert!(retained < 1024 * 1024);
        let mut ids = ids.into_iter();
        assert_eq!(ids.next(), Some(alice));
        assert_eq!(budget.available(), retained);
        assert_eq!(ids.next(), None);
        drop(ids);
        assert_eq!(budget.available(), 1024 * 1024);
        assert!(matches!(
            prepared_context
                .lookup_managed_equality_union(
                    crate::index_lifecycle::IndexElementKind::Node,
                    &missing_key,
                    &batch_values,
                )
                .await,
            Err(HelixDbError::IndexLifecycleUnavailable { .. })
        ));
        prepared_context
            .close_request_read_view()
            .expect("prepared read view closes");

        let fallback_db = test_support::open_db("access-corrupt-exact-equality").await;
        let corrupt_identity = secondary_identity(
            crate::index_lifecycle::IndexIdentityFamily::SecondaryEquality,
            crate::index_lifecycle::IndexElementKind::Node,
            "Corrupt",
            "status",
        )
        .unwrap();
        let building_definition =
            crate::index_lifecycle::ValidatedDynamicIndexDefinition::try_from(
                crate::config::SecondaryIndexDefinition::node_equality("Building", "status")
                    .unwrap(),
            )
            .unwrap();
        let building_identity = building_definition.identity();
        let building_record = crate::index_lifecycle::IndexRecordV2::building(
            crate::index_lifecycle::IndexId::initial(),
            building_definition,
            crate::index_lifecycle::IndexRevision::initial(),
            crate::index_lifecycle::PhysicalGeneration::Secondary {
                generation: crate::index_lifecycle::IndexGenerationId::initial(),
            },
            crate::index_lifecycle::IndexOperationId::new_v4(),
        )
        .unwrap();
        let index_key = |identity| {
            crate::encoding::v2::keys::ManagedIndexKey::Data {
                scope: DataScope::LegacyUnscoped,
                kind: crate::encoding::v2::keys::ScopedKey::index_record(identity),
            }
            .to_bytes()
        };
        fallback_db
            .inner_db()
            .put(
                index_key(corrupt_identity),
                bytes::Bytes::from_static(b"corrupt"),
            )
            .await
            .unwrap();
        fallback_db
            .inner_db()
            .put(
                index_key(building_identity),
                crate::encoding::v2::values::encode_index_record(&building_record),
            )
            .await
            .unwrap();
        let mut fallback_context =
            ExecutionContext::new(&fallback_db, context::ParamBindings::default());
        fallback_context.enable_request_read_view().await.unwrap();
        for label in ["Corrupt", "Building"] {
            let key = catalog::ScopedPropertyKey::try_new(label, "status").unwrap();
            assert!(fallback_context
                .lookup_managed_equality_literal_batch(
                    crate::index_lifecycle::IndexElementKind::Node,
                    &key,
                    &batch_values,
                )
                .await
                .is_err());
        }
        fallback_context.close_request_read_view().unwrap();
    }

    #[cfg_attr(test, tokio::test)]
    async fn active_transaction_dispatches_index_lookup_contracts() {
        let config = test_support::in_memory_config("access-active-index-lookups")
            .with_equality_index("User", "status")
            .with_edge_equality_index("FOLLOWS", "status");
        let db = test_support::open_db_with_config(config).await;
        let alice = test_support::add_node_with_properties(
            &db,
            "User",
            vec![("status", PropertyValue::from("active"))],
        )
        .await;
        let bob = test_support::add_user(&db, "bob").await;
        let edge = test_support::add_edge_with_properties(
            &db,
            alice,
            bob,
            "FOLLOWS",
            vec![("status", PropertyValue::from("active"))],
        )
        .await;
        let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
        context
            .enable_request_write_scope()
            .await
            .expect("transaction and its exact mutation catalog open together");
        let node_key = catalog::ScopedPropertyKey::try_new("User", "status").unwrap();
        let missing_key = catalog::ScopedPropertyKey::try_new("Missing", "status").unwrap();

        assert_eq!(
            context
                .lookup_managed_equality_literal_batch(
                    crate::index_lifecycle::IndexElementKind::Node,
                    &node_key,
                    &[
                        DbPropertyValue::String("active".to_string()),
                        DbPropertyValue::String("missing".to_string()),
                    ],
                )
                .await
                .expect("transaction exact literal batch succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![alice]
        );
        assert_eq!(
            context
                .lookup_managed_equality_point_exact(
                    crate::index_lifecycle::IndexElementKind::Node,
                    &node_key,
                    &DbPropertyValue::String("active".to_string()),
                    false,
                )
                .await
                .expect("transaction exact point read succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![alice]
        );
        assert!(context
            .lookup_managed_equality_literal_batch(
                crate::index_lifecycle::IndexElementKind::Node,
                &missing_key,
                &[
                    DbPropertyValue::String("active".to_string()),
                    DbPropertyValue::String("missing".to_string()),
                ],
            )
            .await
            .is_err());
        assert!(context
            .lookup_managed_equality_point_exact(
                crate::index_lifecycle::IndexElementKind::Node,
                &missing_key,
                &DbPropertyValue::String("active".to_string()),
                false,
            )
            .await
            .is_err());
        assert!(context
            .lookup_managed_equality_point_exact(
                crate::index_lifecycle::IndexElementKind::Node,
                &node_key,
                &DbPropertyValue::String("active".to_string()),
                true,
            )
            .await
            .is_err());

        assert_eq!(
            context
                .lookup_equality_index_set(
                    &crate::config::scoped_secondary_index_property("User", "status"),
                    &DbPropertyValue::String("active".to_string()),
                )
                .await
                .expect("transaction node equality lookup succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![alice]
        );
        assert_eq!(
            context
                .lookup_global_edge_equality_index(
                    &crate::config::scoped_secondary_index_property("FOLLOWS", "status"),
                    &DbPropertyValue::String("active".to_string()),
                )
                .await
                .expect("transaction edge equality lookup succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![edge]
        );
        assert_eq!(
            context
                .lookup_neighbors_by_label(
                    crate::encoding::indexes::EdgeDirection::In,
                    bob,
                    "FOLLOWS"
                )
                .await
                .expect("transaction in-neighbor lookup succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![alice]
        );
        assert_eq!(
            context
                .get_edge_endpoints(edge)
                .await
                .expect("transaction endpoint lookup succeeds"),
            Some((alice, bob))
        );
        assert_eq!(
            context
                .lookup_edge_pair_index(alice, bob)
                .await
                .expect("transaction edge pair lookup succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![edge]
        );
        assert!(context
            .lookup_edge_pair_index(bob, alice)
            .await
            .expect("transaction reverse pair lookup succeeds")
            .is_empty());
        context.abort_request_write_scope();
        assert!(context
            .lookup_managed_equality_literal_batch(
                crate::index_lifecycle::IndexElementKind::Node,
                &node_key,
                &[
                    DbPropertyValue::String("active".to_string()),
                    DbPropertyValue::String("missing".to_string()),
                ],
            )
            .await
            .is_err());
        assert!(context
            .lookup_managed_equality_point_exact(
                crate::index_lifecycle::IndexElementKind::Node,
                &node_key,
                &DbPropertyValue::String("active".to_string()),
                false,
            )
            .await
            .is_err());
        context
            .enable_request_read_view()
            .await
            .expect("exact fallback request snapshot opens");
        assert_eq!(
            context
                .lookup_managed_equality_literal_batch(
                    crate::index_lifecycle::IndexElementKind::Node,
                    &node_key,
                    &[
                        DbPropertyValue::String("active".to_string()),
                        DbPropertyValue::String("missing".to_string()),
                    ],
                )
                .await
                .expect("snapshot fallback literal batch succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![alice]
        );
        assert_eq!(
            context
                .lookup_managed_equality_point_exact(
                    crate::index_lifecycle::IndexElementKind::Node,
                    &node_key,
                    &DbPropertyValue::String("active".to_string()),
                    false,
                )
                .await
                .expect("snapshot fallback point read succeeds")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![alice]
        );
        assert!(context
            .lookup_managed_equality_literal_batch(
                crate::index_lifecycle::IndexElementKind::Node,
                &missing_key,
                &[
                    DbPropertyValue::String("active".to_string()),
                    DbPropertyValue::String("missing".to_string()),
                ],
            )
            .await
            .is_err());
        assert!(context
            .lookup_managed_equality_point_exact(
                crate::index_lifecycle::IndexElementKind::Node,
                &missing_key,
                &DbPropertyValue::String("active".to_string()),
                false,
            )
            .await
            .is_err());
        context
            .close_request_read_view()
            .expect("exact fallback request snapshot closes");
    }

    #[cfg_attr(test, tokio::test)]
    async fn request_snapshot_excludes_concurrent_edge_index_and_endpoint_phantoms() {
        let db = test_support::open_db("access-edge-index-request-snapshot").await;
        let alice = test_support::add_user(&db, "alice").await;
        let bob = test_support::add_user(&db, "bob").await;
        let carol = test_support::add_user(&db, "carol").await;
        let original = test_support::add_edge(&db, alice, bob, "FOLLOWS").await;
        let mut context = ExecutionContext::new(&db, context::ParamBindings::default());
        context
            .enable_request_read_view()
            .await
            .expect("request snapshot opens");

        let concurrent = test_support::add_edge(&db, alice, carol, "FOLLOWS").await;

        assert_eq!(
            context
                .lookup_global_edge_label_index("FOLLOWS")
                .await
                .expect("global label lookup uses the request snapshot")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![original]
        );
        assert_eq!(
            context
                .lookup_neighbors_by_label(
                    crate::encoding::indexes::EdgeDirection::Out,
                    alice,
                    "FOLLOWS"
                )
                .await
                .expect("out-neighbor lookup uses the request snapshot")
                .into_iter()
                .collect::<Vec<_>>(),
            vec![bob]
        );
        assert!(context
            .lookup_neighbors_by_label(
                crate::encoding::indexes::EdgeDirection::In,
                carol,
                "FOLLOWS"
            )
            .await
            .expect("in-neighbor lookup uses the request snapshot")
            .is_empty());
        assert!(context
            .lookup_edge_pair_index(alice, carol)
            .await
            .expect("edge-pair lookup uses the request snapshot")
            .is_empty());
        assert_eq!(
            context
                .get_edge_endpoints(concurrent)
                .await
                .expect("endpoint lookup uses the request snapshot"),
            None
        );
        context
            .close_request_read_view()
            .expect("request snapshot closes");
    }
}
