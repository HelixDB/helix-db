//! Graph element row materialization.

use helix_planner::ir;

use super::super::{
    ElementRef, ExecutionContext, ExecutionRow, ExecutionValue, RowVirtualProperties,
};
use crate::encoding::keys;
use crate::encoding::property::property_value::PropertyValue as DbPropertyValue;
use crate::error::{HelixDbError, Result};
use crate::search::text::TextSearchHit;
use crate::search::vector::{DistanceOutputVersion, TypedVectorSearchResult, VectorEntityId};

impl<'db> ExecutionContext<'db> {
    pub(in crate::execution::interpreter) fn verified_node_rows(
        &self,
        ids: Vec<u64>,
    ) -> Result<ExecutionValue> {
        ids.iter()
            .try_for_each(|_| self.check_execution_deadline())?;
        Ok(ExecutionValue::Stream(
            ids.into_iter()
                .map(|id| ExecutionRow::current(ElementRef::Node(id)))
                .collect(),
        ))
    }

    pub(in crate::execution::interpreter) fn verified_edge_rows(
        &self,
        ids: Vec<u64>,
    ) -> Result<ExecutionValue> {
        ids.iter()
            .try_for_each(|_| self.check_execution_deadline())?;
        Ok(ExecutionValue::Stream(
            ids.into_iter()
                .map(|id| ExecutionRow::current(ElementRef::Edge(id)))
                .collect(),
        ))
    }

    pub(in crate::execution::interpreter) async fn node_rows(
        &self,
        ids: Vec<u64>,
    ) -> Result<ExecutionValue> {
        self.node_row_vec(ids).await.map(ExecutionValue::Stream)
    }

    pub(in crate::execution::interpreter) async fn node_row_vec(
        &self,
        ids: Vec<u64>,
    ) -> Result<Vec<ExecutionRow>> {
        let retained = match self.active_write_tx() {
            Some(active) => {
                let mut exists = Vec::with_capacity(ids.len());
                for batch in ids.chunks(EXISTENCE_BATCH_ROWS) {
                    batch
                        .iter()
                        .try_for_each(|_| self.check_execution_deadline())?;
                    exists.extend(self.write_nodes_exist(active, batch).await?);
                }
                ids.into_iter()
                    .zip(exists)
                    .filter_map(|(id, exists)| exists.then_some(id))
                    .collect()
            }
            None => {
                self.retain_existing(ids, |id| {
                    keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(*id))
                })
                .await?
            }
        };
        Ok(retained
            .into_iter()
            .map(|id| ExecutionRow::current(ElementRef::Node(id)))
            .collect())
    }

    pub(in crate::execution::interpreter) async fn edge_rows(
        &self,
        ids: Vec<u64>,
    ) -> Result<ExecutionValue> {
        self.edge_row_vec(ids).await.map(ExecutionValue::Stream)
    }

    pub(in crate::execution::interpreter) async fn edge_row_vec(
        &self,
        ids: Vec<u64>,
    ) -> Result<Vec<ExecutionRow>> {
        Ok(self
            .retain_existing(ids, |id| {
                keys::DataKeyKind::EdgeEndpoints(keys::EdgeEndpointsKey::new(*id))
            })
            .await?
            .into_iter()
            .map(|id| ExecutionRow::current(ElementRef::Edge(id)))
            .collect())
    }

    pub(in crate::execution::interpreter) async fn node_search_rows(
        &self,
        results: Vec<TypedVectorSearchResult>,
    ) -> Result<ExecutionValue> {
        self.node_search_row_vec(results)
            .await
            .map(ExecutionValue::Stream)
    }

    /// Keeps the node hits whose record still exists, in rank order. A hit
    /// bound to an edge generation fails the batch before any read.
    pub(in crate::execution::interpreter) async fn node_search_row_vec(
        &self,
        results: Vec<TypedVectorSearchResult>,
    ) -> Result<Vec<ExecutionRow>> {
        let hits = results
            .into_iter()
            .map(|result| match result.entity_id() {
                VectorEntityId::Node(id) => Ok((id, result)),
                VectorEntityId::Edge(_) => Err(HelixDbError::InvariantViolation(
                    "edge-bound vector result reached node row materialization".to_string(),
                )),
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(self
            .retain_existing(hits, |(id, _)| {
                keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(*id))
            })
            .await?
            .into_iter()
            .map(|(id, result)| search_row(ElementRef::Node(id), result))
            .collect())
    }

    pub(in crate::execution::interpreter) async fn edge_search_rows(
        &self,
        results: Vec<TypedVectorSearchResult>,
    ) -> Result<ExecutionValue> {
        self.edge_search_row_vec(results)
            .await
            .map(ExecutionValue::Stream)
    }

    /// Keeps the edge hits whose record still exists, in rank order. A hit
    /// bound to a node generation fails the batch before any read.
    pub(in crate::execution::interpreter) async fn edge_search_row_vec(
        &self,
        results: Vec<TypedVectorSearchResult>,
    ) -> Result<Vec<ExecutionRow>> {
        let hits = results
            .into_iter()
            .map(|result| match result.entity_id() {
                VectorEntityId::Edge(id) => Ok((id, result)),
                VectorEntityId::Node(_) => Err(HelixDbError::InvariantViolation(
                    "node-bound vector result reached edge row materialization".to_string(),
                )),
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(self
            .retain_existing(hits, |(id, _)| {
                keys::DataKeyKind::EdgeEndpoints(keys::EdgeEndpointsKey::new(*id))
            })
            .await?
            .into_iter()
            .map(|(id, result)| search_row(ElementRef::Edge(id), result))
            .collect())
    }

    pub(in crate::execution::interpreter) async fn node_text_search_rows(
        &self,
        results: Vec<TextSearchHit>,
    ) -> Result<ExecutionValue> {
        self.node_text_search_row_vec(results)
            .await
            .map(ExecutionValue::Stream)
    }

    pub(in crate::execution::interpreter) async fn node_text_search_row_vec(
        &self,
        results: Vec<TextSearchHit>,
    ) -> Result<Vec<ExecutionRow>> {
        Ok(self
            .retain_existing(results, |hit| {
                keys::DataKeyKind::NodeProperty(keys::NodePropertyKey::new(hit.entity_id))
            })
            .await?
            .into_iter()
            .map(|hit| text_search_row(ElementRef::Node(hit.entity_id), hit))
            .collect())
    }

    pub(in crate::execution::interpreter) async fn edge_text_search_rows(
        &self,
        results: Vec<TextSearchHit>,
    ) -> Result<ExecutionValue> {
        self.edge_text_search_row_vec(results)
            .await
            .map(ExecutionValue::Stream)
    }

    pub(in crate::execution::interpreter) async fn edge_text_search_row_vec(
        &self,
        results: Vec<TextSearchHit>,
    ) -> Result<Vec<ExecutionRow>> {
        Ok(self
            .retain_existing(results, |hit| {
                keys::DataKeyKind::EdgeEndpoints(keys::EdgeEndpointsKey::new(hit.entity_id))
            })
            .await?
            .into_iter()
            .map(|hit| text_search_row(ElementRef::Edge(hit.entity_id), hit))
            .collect())
    }

    /// Keeps the `items` whose stored record exists, in input order.
    ///
    /// The deadline is checked per item before any read. Records are read
    /// [`EXISTENCE_BATCH_ROWS`] at a time through one overlapped multi-get,
    /// so a cold batch waits for a few block fetches rather than one per
    /// item, and at most one batch of values is held at once.
    async fn retain_existing<T>(
        &self,
        items: Vec<T>,
        record: impl Fn(&T) -> keys::DataKeyKind<'static>,
    ) -> Result<Vec<T>> {
        let mut exists = Vec::with_capacity(items.len());
        for batch in items.chunks(EXISTENCE_BATCH_ROWS) {
            let keys = batch
                .iter()
                .map(|item| {
                    self.check_execution_deadline()?;
                    Ok(self.storage_key(record(item)))
                })
                .collect::<Result<Vec<_>>>()?;
            exists.extend(self.multi_get_raw(&keys).await?.iter().map(Option::is_some));
        }
        Ok(items
            .into_iter()
            .zip(exists)
            .filter_map(|(item, exists)| exists.then_some(item))
            .collect())
    }
}

/// Records one existence batch reads. Bounds the values held at once (a
/// record can carry an embedding) and matches the planner's record batch.
const EXISTENCE_BATCH_ROWS: usize = helix_planner::cost::RECORD_BATCH_ROWS as usize;

fn search_row(element: ElementRef, result: TypedVectorSearchResult) -> ExecutionRow {
    let distance = result.materialize_distance(DistanceOutputVersion::CurrentScore);
    ExecutionRow::current_with_virtual_properties(
        element,
        RowVirtualProperties::from_one(
            ir::NonEmptyString::new("$distance").expect("distance virtual property is non-empty"),
            DbPropertyValue::F64(distance.value() as f64),
        ),
    )
}

fn text_search_row(element: ElementRef, result: TextSearchHit) -> ExecutionRow {
    ExecutionRow::current_with_virtual_properties(
        element,
        RowVirtualProperties::from_one(
            ir::NonEmptyString::new("$score").expect("score virtual property is non-empty"),
            DbPropertyValue::F64(f64::from(result.score)),
        ),
    )
}

#[cfg(test)]
mod tests;
