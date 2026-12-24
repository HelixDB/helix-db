//! Range-index executable access contracts.
//!
//! This module owns executable node/edge range-index scans, dynamic bound
//! evaluation, and the storage-facing direction mapping. Configured indexes
//! keep their deployed path. A present canonical V2 identity must be Active,
//! lease-revalidated, and scanned through its generation-qualified rows.

use helix_planner::{catalog, ir, properties};
use slatedb::DbReadOps;

use super::super::stream::ast_to_db_value;
use super::super::*;
use crate::encoding::indexes::range::RangeIndexDirection as StorageRangeIndexDirection;
#[cfg(test)]
use crate::HelixStorage;

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter) async fn open_range_cursor(
        &self,
        element: crate::index_lifecycle::IndexElementKind,
        key: &catalog::ScopedPropertyDirectionKey,
        range: &ir::IndexRange,
        iteration: ir::RangeScanIteration,
        residual: &[super::OrderedResidual],
    ) -> Result<crate::index_lifecycle::secondary::OrderedRangeCursor> {
        self.row_memory.iter().for_each(|budget| {
            budget.record_reads(crate::cypher::StorageReadUsage {
                scans: 1,
                ..Default::default()
            })
        });
        let identity =
            secondary_range_identity(element, key.label.as_ref(), key.property.as_ref())?;
        let direction = storage_range_direction(key.direction);
        let query = match range_query(self, range)? {
            OwnedRangeQuery::All => None,
            OwnedRangeQuery::Bounded(query) => Some(query),
        };
        if let Some(active) = self.active_write_tx() {
            let handle =
                active_range_handle_in_view(self, &active.txn, &identity, direction).await?;
            return Ok(crate::index_lifecycle::secondary::OrderedRangeCursor::open(
                &active.txn,
                handle,
                query,
                iteration,
            )
            .await?
            .with_residual(residual_in_view(self, &active.txn, residual).await?));
        }
        if let Some(view) = self.request_read_view() {
            let handle = active_range_handle_in_view(self, view, &identity, direction).await?;
            return Ok(crate::index_lifecycle::secondary::OrderedRangeCursor::open(
                view, handle, query, iteration,
            )
            .await?
            .with_residual(residual_in_view(self, view, residual).await?));
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        let handle =
                            active_range_handle_in_view(self, reader.as_ref(), &identity, direction)
                                .await?;
                        Ok(crate::index_lifecycle::secondary::OrderedRangeCursor::open(
                            reader.as_ref(),
                            handle,
                            query,
                            iteration,
                        )
                        .await?
                        .with_residual(residual_in_view(self, reader.as_ref(), residual).await?))
                    }
                    HelixStorage::Writer(writer) => {
                        let handle =
                            active_range_handle_in_view(self, writer.db(), &identity, direction)
                                .await?;
                        Ok(crate::index_lifecycle::secondary::OrderedRangeCursor::open(
                            writer.db(),
                            handle,
                            query,
                            iteration,
                        )
                        .await?
                        .with_residual(residual_in_view(self, writer.db(), residual).await?))
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "range cursor escaped request read view".into(),
            )),
        )
    }

    /// The next row of `cursor`, whose consumer takes at most `demand` more,
    /// this one included, or an unknown number.
    pub(in crate::execution::interpreter) async fn next_range_cursor(
        &self,
        cursor: &mut crate::index_lifecycle::secondary::OrderedRangeCursor,
        demand: Option<core::num::NonZeroUsize>,
    ) -> Result<Option<u64>> {
        if let Some(active) = self.active_write_tx() {
            return cursor.next(&active.txn, demand, self).await;
        }
        if let Some(view) = self.request_read_view() {
            return cursor.next(view, demand, self).await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => cursor.next(reader.as_ref(), demand, self).await,
                    HelixStorage::Writer(writer) => cursor.next(writer.db(), demand, self).await,
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "range cursor escaped request read view".into(),
            )),
        )
    }

    pub(in crate::execution::interpreter) async fn range_lane_owners(
        &self,
        element: crate::index_lifecycle::IndexElementKind,
        key: &catalog::ScopedPropertyDirectionKey,
    ) -> Result<roaring::RoaringTreemap> {
        self.row_memory.iter().for_each(|budget| {
            budget.record_reads(crate::cypher::StorageReadUsage {
                scans: 1,
                ..Default::default()
            })
        });
        let identity =
            secondary_range_identity(element, key.label.as_ref(), key.property.as_ref())?;
        let direction = storage_range_direction(key.direction);
        let deadline = || self.check_execution_deadline();
        if let Some(active) = self.active_write_tx() {
            let handle =
                active_range_handle_in_view(self, &active.txn, &identity, direction).await?;
            return crate::index_lifecycle::secondary::range_lane_owners(
                &active.txn,
                &handle,
                &deadline,
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            let handle = active_range_handle_in_view(self, view, &identity, direction).await?;
            return crate::index_lifecycle::secondary::range_lane_owners(view, &handle, &deadline)
                .await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        let handle =
                            active_range_handle_in_view(self, reader.as_ref(), &identity, direction)
                                .await?;
                        crate::index_lifecycle::secondary::range_lane_owners(
                            reader.as_ref(),
                            &handle,
                            &deadline,
                        )
                        .await
                    }
                    HelixStorage::Writer(writer) => {
                        let handle =
                            active_range_handle_in_view(self, writer.db(), &identity, direction)
                                .await?;
                        crate::index_lifecycle::secondary::range_lane_owners(
                            writer.db(),
                            &handle,
                            &deadline,
                        )
                        .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "range lane scan escaped request read view".into(),
            )),
        )
    }

    pub(in crate::execution::interpreter) async fn verify_missing_property_candidates(
        &self,
        element: crate::index_lifecycle::IndexElementKind,
        key: &catalog::ScopedPropertyDirectionKey,
        candidates: roaring::RoaringTreemap,
    ) -> Result<crate::query_resources::bitmap::Bitmap> {
        let label = crate::index_lifecycle::secondary::UnindexedLabel {
            scope: self.tenant_scope,
            kind: element,
            label: key.label.as_ref(),
            property: key.property.as_ref(),
        };
        let deadline = || self.check_execution_deadline();
        let budget = self.row_memory.as_ref();
        if let Some(active) = self.active_write_tx() {
            return crate::index_lifecycle::secondary::verified_unindexed_rows(
                &active.txn,
                label,
                candidates,
                |value| value.is_none(),
                &deadline,
                budget,
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            return crate::index_lifecycle::secondary::verified_unindexed_rows(
                view,
                label,
                candidates,
                |value| value.is_none(),
                &deadline,
                budget,
            )
            .await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        crate::index_lifecycle::secondary::verified_unindexed_rows(
                            reader.as_ref(),
                            label,
                            candidates,
                            |value| value.is_none(),
                            &deadline,
                            budget,
                        )
                        .await
                    }
                    HelixStorage::Writer(writer) => {
                        crate::index_lifecycle::secondary::verified_unindexed_rows(
                            writer.db(),
                            label,
                            candidates,
                            |value| value.is_none(),
                            &deadline,
                            budget,
                        )
                        .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                "missing-property verification escaped request read view".into(),
            )),
        )
    }

    pub(in crate::execution::interpreter) async fn node_range_index_count_with_membership(
        &self,
        key: &catalog::ScopedPropertyDirectionKey,
        range: &ir::IndexRange,
        membership: &[&roaring::RoaringTreemap],
        limit: Option<usize>,
    ) -> Result<usize> {
        self.range_index_count_with_membership(
            crate::index_lifecycle::IndexElementKind::Node,
            key,
            range,
            membership,
            limit,
        )
        .await
    }

    pub(in crate::execution::interpreter) async fn edge_range_index_count_with_membership(
        &self,
        key: &catalog::ScopedPropertyDirectionKey,
        range: &ir::IndexRange,
        membership: &[&roaring::RoaringTreemap],
        limit: Option<usize>,
    ) -> Result<usize> {
        self.range_index_count_with_membership(
            crate::index_lifecycle::IndexElementKind::Edge,
            key,
            range,
            membership,
            limit,
        )
        .await
    }

    async fn range_index_count_with_membership(
        &self,
        element_kind: crate::index_lifecycle::IndexElementKind,
        key: &catalog::ScopedPropertyDirectionKey,
        range: &ir::IndexRange,
        membership: &[&roaring::RoaringTreemap],
        limit: Option<usize>,
    ) -> Result<usize> {
        let direction = storage_range_direction(key.direction);
        let query = range_query(self, range)?;
        let identity =
            secondary_range_identity(element_kind, key.label.as_ref(), key.property.as_ref())?;
        if let Some(active) = self.active_write_tx() {
            return count_range_with_membership_in_view(
                self,
                &active.txn,
                &identity,
                &query,
                direction,
                limit,
                membership,
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            return count_range_with_membership_in_view(
                self, view, &identity, &query, direction, limit, membership,
            )
            .await;
        }
        Err(HelixDbError::InvariantViolation(
            "filtered secondary range lookup escaped its request read view".to_string(),
        ))
    }

    pub(in crate::execution::interpreter) async fn node_range_index_ids(
        &self,
        key: &catalog::ScopedPropertyDirectionKey,
        range: &ir::IndexRange,
        limit: Option<properties::PositiveUsize>,
    ) -> Result<Vec<u64>> {
        self.range_index_ids(
            crate::index_lifecycle::IndexElementKind::Node,
            key,
            range,
            ir::RangeScanIteration::Forward,
            &[],
            &[],
            limit,
        )
        .await
    }

    pub(in crate::execution::interpreter) async fn edge_range_index_ids(
        &self,
        key: &catalog::ScopedPropertyDirectionKey,
        range: &ir::IndexRange,
        limit: Option<properties::PositiveUsize>,
    ) -> Result<Vec<u64>> {
        self.range_index_ids(
            crate::index_lifecycle::IndexElementKind::Edge,
            key,
            range,
            ir::RangeScanIteration::Forward,
            &[],
            &[],
            limit,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::execution::interpreter) async fn range_index_ids(
        &self,
        element_kind: crate::index_lifecycle::IndexElementKind,
        key: &catalog::ScopedPropertyDirectionKey,
        range: &ir::IndexRange,
        iteration: ir::RangeScanIteration,
        membership: &[&roaring::RoaringTreemap],
        residual: &[super::OrderedResidual],
        limit: Option<properties::PositiveUsize>,
    ) -> Result<Vec<u64>> {
        self.check_execution_deadline()?;
        let direction = storage_range_direction(key.direction);
        let limit = limit.map(properties::PositiveUsize::get);
        let query = range_query(self, range)?;
        let query = match &query {
            OwnedRangeQuery::All => None,
            OwnedRangeQuery::Bounded(query) => Some(query),
        };
        let identity =
            secondary_range_identity(element_kind, key.label.as_ref(), key.property.as_ref())?;
        if let Some(active) = self.active_write_tx() {
            return scan_managed_range_in_view(
                self,
                &active.txn,
                &identity,
                query,
                direction,
                iteration,
                membership,
                residual,
                limit,
            )
            .await;
        }
        if let Some(view) = self.request_read_view() {
            return scan_managed_range_in_view(
                self, view, &identity, query, direction, iteration, membership, residual, limit,
            )
            .await;
        }
        outside_request_view!(
            relaxed: {
                match self.db.storage() {
                    HelixStorage::Reader(reader) => {
                        scan_managed_range_in_view(
                            self,
                            reader.as_ref(),
                            &identity,
                            query,
                            direction,
                            iteration,
                            membership,
                            residual,
                            limit,
                        )
                        .await
                    }
                    HelixStorage::Writer(writer) => {
                        scan_managed_range_in_view(
                            self,
                            writer.db(),
                            &identity,
                            query,
                            direction,
                            iteration,
                            membership,
                            residual,
                            limit,
                        )
                        .await
                    }
                }
            },
            closed: Err(HelixDbError::InvariantViolation(
                match element_kind {
                    crate::index_lifecycle::IndexElementKind::Node => {
                        "node secondary range lookup escaped its request read view"
                    }
                    crate::index_lifecycle::IndexElementKind::Edge => {
                        "edge secondary range lookup escaped its request read view"
                    }
                }
                .to_string(),
            )),
        )
    }

    /// The check of `range` on `key`'s property made on another range scan's
    /// records, or `None` when that property's range index would serve no row.
    ///
    /// The property's own index is not read, so its lifecycle state does not
    /// matter: the check reads the authoritative record it would be built from.
    pub(in crate::execution::interpreter) fn residual_range(
        &self,
        key: &catalog::ScopedPropertyDirectionKey,
        range: &ir::IndexRange,
    ) -> Result<Option<crate::index_lifecycle::secondary::ResidualRange>> {
        crate::index_lifecycle::secondary::ResidualRange::new(
            key.property.as_ref().to_owned(),
            storage_range_direction(key.direction),
            match range_query(self, range)? {
                OwnedRangeQuery::All => None,
                OwnedRangeQuery::Bounded(query) => Some(query),
            },
        )
    }
}

/// Constructs the direction-independent identity for one range index.
///
/// Direction remains part of the validated definition carried by the Active
/// handle and is checked against the planner request before physical I/O.
pub(in crate::execution::interpreter) fn secondary_range_identity(
    element_kind: crate::index_lifecycle::IndexElementKind,
    label: &str,
    property: &str,
) -> Result<crate::index_lifecycle::IndexIdentity> {
    Ok(crate::index_lifecycle::IndexIdentity::new(
        crate::index_lifecycle::IndexIdentityFamily::SecondaryRange,
        element_kind,
        crate::index_lifecycle::IndexComponent::try_new("label", label)?,
        crate::index_lifecycle::IndexComponent::try_new("property", property)?,
    ))
}

/// Resolves, leases, and scans a present canonical range identity.
///
/// An absent/non-Active record or direction mismatch fails closed.
#[allow(clippy::too_many_arguments)]
async fn scan_managed_range_in_view(
    context: &ExecutionContext<'_>,
    reader: &(impl DbReadOps + Send + Sync),
    identity: &crate::index_lifecycle::IndexIdentity,
    query: Option<&crate::index_lifecycle::secondary::SecondaryRangeQuery>,
    requested_direction: StorageRangeIndexDirection,
    iteration: ir::RangeScanIteration,
    membership: &[&roaring::RoaringTreemap],
    residual: &[super::OrderedResidual],
    limit: Option<usize>,
) -> Result<Vec<u64>> {
    let active =
        active_range_handle_in_view(context, reader, identity, requested_direction).await?;
    let residual = residual_in_view(context, reader, residual).await?;
    crate::index_lifecycle::secondary::scan_active_range_generation_ordered(
        reader, &active, query, iteration, limit, membership, &residual, context,
    )
    .await
}

/// The checks of `residual`, each raced range on its index's Active handle in
/// `reader`, the view the driver scan reads.
async fn residual_in_view(
    context: &ExecutionContext<'_>,
    reader: &(impl DbReadOps + Send + Sync),
    residual: &[super::OrderedResidual],
) -> Result<Vec<crate::index_lifecycle::secondary::ResidualCheck>> {
    use crate::index_lifecycle::secondary;
    use futures::{StreamExt, TryStreamExt};
    futures::stream::iter(residual)
        .then(|residual| async move {
            match residual {
                super::OrderedResidual::Equality(equality) => {
                    Ok(secondary::ResidualCheck::Equality(equality.clone()))
                }
                super::OrderedResidual::Range { range, raced: None } => Ok(
                    secondary::ResidualCheck::Range(secondary::ResidualRange::clone(range)),
                ),
                super::OrderedResidual::Range {
                    range,
                    raced: Some(identity),
                } => secondary::ResidualRange::clone(range)
                    .raced(
                        active_range_handle_in_view(context, reader, identity, range.direction())
                            .await?,
                    )
                    .map(secondary::ResidualCheck::Range),
            }
        })
        .try_collect()
        .await
}

async fn active_range_handle_in_view(
    context: &ExecutionContext<'_>,
    reader: &(impl DbReadOps + Send + Sync),
    identity: &crate::index_lifecycle::IndexIdentity,
    requested_direction: StorageRangeIndexDirection,
) -> Result<crate::index_lifecycle::ActiveIndexHandle> {
    let Some(record) = crate::index_lifecycle::repository::load_index_record(
        reader,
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
    let Some(definition) = active.secondary_definition() else {
        return Err(HelixDbError::IndexCatalogCorruption(
            "secondary range identity resolved another Active family".to_string(),
        ));
    };
    let configured_direction = match definition.direction() {
        crate::config::RangeIndexDirection::Asc => StorageRangeIndexDirection::Asc,
        crate::config::RangeIndexDirection::Desc => StorageRangeIndexDirection::Desc,
    };
    if configured_direction != requested_direction {
        return Err(HelixDbError::IndexCatalogCorruption(
            "planner range direction disagrees with its Active secondary definition".to_string(),
        ));
    }
    Ok(active)
}

async fn count_range_with_membership_in_view(
    context: &ExecutionContext<'_>,
    reader: &(impl DbReadOps + Send + Sync),
    identity: &crate::index_lifecycle::IndexIdentity,
    query: &OwnedRangeQuery,
    requested_direction: StorageRangeIndexDirection,
    limit: Option<usize>,
    membership: &[&roaring::RoaringTreemap],
) -> Result<usize> {
    let managed_query = match query {
        OwnedRangeQuery::All => None,
        OwnedRangeQuery::Bounded(query) => Some(query),
    };
    let active =
        active_range_handle_in_view(context, reader, identity, requested_direction).await?;
    crate::index_lifecycle::secondary::count_active_range_generation_with_membership(
        reader,
        &active,
        managed_query,
        limit,
        membership,
        context,
    )
    .await
}

enum OwnedRangeQuery {
    All,
    Bounded(crate::index_lifecycle::secondary::SecondaryRangeQuery),
}

fn range_query(ctx: &ExecutionContext<'_>, range: &ir::IndexRange) -> Result<OwnedRangeQuery> {
    match range {
        ir::IndexRange::All => Ok(OwnedRangeQuery::All),
        ir::IndexRange::Lower { lower } => {
            let value = range_value(ctx, bound_value(lower))?;
            Ok(OwnedRangeQuery::Bounded(
                crate::index_lifecycle::secondary::SecondaryRangeQuery::Lower {
                    value,
                    inclusive: bound_is_inclusive(lower),
                },
            ))
        }
        ir::IndexRange::Upper { upper } => {
            let value = range_value(ctx, bound_value(upper))?;
            Ok(OwnedRangeQuery::Bounded(
                crate::index_lifecycle::secondary::SecondaryRangeQuery::Upper {
                    value,
                    inclusive: bound_is_inclusive(upper),
                },
            ))
        }
        ir::IndexRange::Between(bounds) => {
            let lower = range_value(ctx, bound_value(bounds.lower()))?;
            let upper = range_value(ctx, bound_value(bounds.upper()))?;
            Ok(OwnedRangeQuery::Bounded(
                crate::index_lifecycle::secondary::SecondaryRangeQuery::Between {
                    lower,
                    lower_inclusive: bound_is_inclusive(bounds.lower()),
                    upper,
                    upper_inclusive: bound_is_inclusive(bounds.upper()),
                },
            ))
        }
    }
}

fn bound_is_inclusive(bound: &ir::IndexBound) -> bool {
    matches!(bound, ir::IndexBound::Inclusive(_))
}

fn bound_value(bound: &ir::IndexBound) -> &ir::RangeIndexValue {
    match bound {
        ir::IndexBound::Inclusive(value) | ir::IndexBound::Exclusive(value) => value,
    }
}

fn range_value(
    ctx: &ExecutionContext<'_>,
    value: &ir::RangeIndexValue,
) -> Result<crate::encoding::property::property_value::PropertyValue> {
    Ok(match value {
        ir::RangeIndexValue::Literal(value) => ast_to_db_value(value.to_property_value()),
        ir::RangeIndexValue::Param(param) => ctx.param_value(param)?,
    })
}

fn storage_range_direction(
    direction: helix_ast::index::RangeIndexDirection,
) -> StorageRangeIndexDirection {
    match direction {
        helix_ast::index::RangeIndexDirection::Asc => StorageRangeIndexDirection::Asc,
        helix_ast::index::RangeIndexDirection::Desc => StorageRangeIndexDirection::Desc,
    }
}

impl crate::index_lifecycle::secondary::ExactRangeScanProgress for ExecutionContext<'_> {
    fn checkpoint(&self) -> Result<()> {
        self.check_execution_deadline()
    }
    fn budget(&self) -> Option<&crate::query_resources::Budget> {
        self.row_memory.as_ref()
    }
    fn shared_reads(&self) -> Option<&crate::query_resources::shared_reads::SharedIndexReads> {
        Some(&self.shared_index_reads)
    }
    // A Cypher request reports each index entry as a scanned row, and the
    // records read to verify entries as a point read or one multi-get.
    fn entry_visited(&self) {
        #[cfg(test)]
        self.range_reads.entry_visited();
        let Some(budget) = &self.row_memory else {
            return;
        };
        budget.record_reads(crate::cypher::StorageReadUsage {
            scan_rows: 1,
            ..Default::default()
        });
    }
    fn authoritative_reads(&self, records: usize) {
        #[cfg(test)]
        self.range_reads.authoritative_reads(records);
        let Some(budget) = &self.row_memory else {
            return;
        };
        budget.record_reads(match records {
            1 => crate::cypher::StorageReadUsage {
                point_gets: 1,
                ..Default::default()
            },
            _ => crate::cypher::StorageReadUsage {
                multi_get_batches: 1,
                multi_get_keys: records,
                ..Default::default()
            },
        });
    }
    #[cfg(test)]
    fn authoritative_decode(&self) {
        self.range_reads.authoritative_decode();
    }
    #[cfg(test)]
    fn stale_candidate(&self) {
        self.range_reads.stale_candidate();
    }
    #[cfg(test)]
    fn fallback_scan(&self) {
        self.range_reads.fallback_scan();
    }
    #[cfg(test)]
    fn retained_ids(&self, count: usize) {
        self.range_reads.retained_ids(count);
    }
}
