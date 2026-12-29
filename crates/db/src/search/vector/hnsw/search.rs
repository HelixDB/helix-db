//! One vector search: the greedy descent through the upper layers, then the
//! layer-0 beam search in [`super::layer0`].
//!
//! `SearchSession` binds one stable read view to one index handle. It reads
//! through typed storage contracts, builds no keys and changes no rows. Every
//! search counts what it reads and hands the counters to the handle's seam,
//! which drops them unless a test observes it.

use std::collections::HashSet;

use slatedb::DbReadOps;

use crate::encoding::NodeId;
use crate::error::HelixDbError;

use super::cut::FittedCut;
use super::index::VectorIndex;
use super::layer0::SearchStats;
use super::model::Candidate;
use crate::search::vector::configuration::ProvenVectorMetadata;
use crate::search::vector::distance::Distance;
use crate::search::vector::item::Item;
use crate::search::vector::storage::{EntryCandidateLayerRow, VectorRows};
use crate::search::vector::unaligned_vector::UnalignedVector;
use crate::search::vector::{SearchParams, SearchResult, ValidatedMetricVector};
use crate::search::vector::{VectorDimension, VectorIndexState};

impl<D: Distance> VectorIndex<D> {
    /// Reads one deployed layer-zero neighbor list through typed storage.
    pub(in crate::search::vector) async fn load_neighbors_layer0(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        node_id: NodeId,
    ) -> Result<Vec<NodeId>, HelixDbError> {
        VectorRows::new(read, self.row_keyspace())
            .layer0_neighbors(node_id)
            .await
    }

    /// Greedily descends one HNSW layer to choose the next entry point.
    ///
    /// The traversal reads only through the caller's stable `DbReadOps` view.
    /// If the starting item is stale or missing, it returns the supplied entry
    /// unchanged so a lower layer can recover without introducing a write-side
    /// repair into read-only search.
    pub(in crate::search::vector) async fn search_layer_greedy(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        query: &Item<'_, D>,
        entry_point: NodeId,
        layer: u16,
    ) -> Result<NodeId, HelixDbError> {
        let mut visited = HashSet::new();
        let mut current = entry_point;
        let mut current_dist = {
            let Some(current_item) = self.get_item_for_layer(read, layer, current).await? else {
                tracing::warn!(
                    index_name = %self.name(),
                    index_id = self.id(),
                    operation = "greedy_search",
                    traversal_layer = layer,
                    stale_entry_point = entry_point,
                    "missing HNSW greedy entry point item; reusing caller-provided entry point"
                );
                return Ok(entry_point);
            };
            Candidate::try_new(current, D::distance(query, &current_item))?.score()
        };

        visited.insert(current);
        loop {
            let neighbors = if layer == 0 {
                self.load_neighbors_layer0(read, current).await?
            } else {
                self.load_upper_neighbors(read, layer, current)
                    .await?
                    .unwrap_or_default()
            };
            let mut changed = false;
            for neighbor_id in neighbors {
                if !visited.insert(neighbor_id) {
                    continue;
                }
                let Some(neighbor_item) = self.get_item_for_layer(read, layer, neighbor_id).await?
                else {
                    continue;
                };
                let distance =
                    Candidate::try_new(neighbor_id, D::distance(query, &neighbor_item))?.score();
                if distance < current_dist {
                    current = neighbor_id;
                    current_dist = distance;
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }
        Ok(current)
    }
}

impl<D: Distance> VectorIndex<D> {
    /// Finds the highest live entry candidate without staging cleanup.
    ///
    /// Search skips corrupt, mismatched, and payload-less candidate rows while
    /// preserving its read-only transaction boundary. Writable pruning remains
    /// owned by mutation repair.
    pub(in crate::search::vector) async fn find_live_entry_candidate_readonly(
        &self,
        read: &(impl DbReadOps + Send + Sync),
    ) -> Result<Option<NodeId>, HelixDbError> {
        let rows = VectorRows::new(read, self.row_keyspace());
        let mut candidates = rows.entry_candidates().await?;

        while let Some(candidate) = candidates.next().await? {
            let layer = candidate.layer();
            let node_id = candidate.node_id();
            let EntryCandidateLayerRow::Present(node_layer) =
                rows.entry_candidate_layer(node_id).await?
            else {
                continue;
            };
            if node_layer != layer {
                continue;
            }
            if self.get_item(read, node_id).await?.is_some() {
                return Ok(Some(node_id));
            }
        }
        Ok(None)
    }
}

/// Scores in-memory vectors exactly as the HNSW kernel scores stored rows.
///
/// Pending-data overlays use this for committed vectors the index worker has
/// not published yet. Query and candidate vectors pass the same metric
/// validation and header construction as stored items, so results merge with
/// physical results under the existing `(score, entity id)` ordering.
pub(crate) fn score_exact_in_memory<'a, D: Distance>(
    query: &[f32],
    dimension: VectorDimension,
    candidates: impl IntoIterator<Item = (NodeId, &'a [f32])>,
) -> Result<Vec<SearchResult>, HelixDbError> {
    let query_vector = ValidatedMetricVector::try_new(
        UnalignedVector::from_slice(query),
        D::SEMANTICS.metric(),
        dimension,
    )
    .map_err(HelixDbError::from)?;
    let query_item = Item::<D> {
        header: D::new_header(query_vector.values()),
        vector: std::borrow::Cow::Borrowed(query_vector.values()),
    };
    let mut results = candidates
        .into_iter()
        .map(|(node_id, vector)| {
            let candidate = ValidatedMetricVector::try_new(
                UnalignedVector::from_slice(vector),
                D::SEMANTICS.metric(),
                dimension,
            )
            .map_err(HelixDbError::from)?;
            let item = Item::<D> {
                header: D::new_header(candidate.values()),
                vector: std::borrow::Cow::Borrowed(candidate.values()),
            };
            let candidate = Candidate::try_new(node_id, D::distance(&query_item, &item))?;
            Ok(SearchResult::new(candidate.node_id, candidate.distance()))
        })
        .collect::<Result<Vec<_>, HelixDbError>>()?;
    results.sort_by(|left, right| {
        left.score()
            .cmp(&right.score())
            .then_with(|| left.entity_id().cmp(&right.entity_id()))
    });
    Ok(results)
}

/// Checks one query against the metric `D` ranks by and the dimension its
/// index stores.
pub(super) fn validated_query<D: Distance>(
    query: &[f32],
    stored_dimension: usize,
) -> Result<ValidatedMetricVector<'_>, HelixDbError> {
    let dimension = VectorDimension::try_new(stored_dimension)
        .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?;
    ValidatedMetricVector::try_new(
        UnalignedVector::from_slice(query),
        D::SEMANTICS.metric(),
        dimension,
    )
    .map_err(HelixDbError::from)
}

/// One vector-search invocation bound to a stable read view.
///
/// The read backend is the narrow `DbReadOps` boundary snapshots,
/// transactions and counting test doubles share.
pub(crate) struct SearchSession<'index, R, D: Distance> {
    index: &'index VectorIndex<D>,
    read: &'index R,
}

impl<'index, R, D> SearchSession<'index, R, D>
where
    R: DbReadOps + Send + Sync,
    D: Distance,
{
    /// Binds one index and stable read view.
    pub(crate) const fn new(index: &'index VectorIndex<D>, read: &'index R) -> Self {
        Self { index, read }
    }

    /// Searches an index whose metadata the caller opened through this
    /// session's read view, so the row is not read a second time.
    pub(crate) async fn run_proven(
        &self,
        metadata: &ProvenVectorMetadata,
        query: &[f32],
        params: &SearchParams,
    ) -> Result<Vec<SearchResult>, HelixDbError> {
        let query_vector = validated_query::<D>(query, metadata.metadata().config.dimension)?;
        self.traverse(metadata.state(), &query_vector, params).await
    }

    /// Runs the single search implementation over one checked query and state.
    async fn traverse(
        &self,
        state: VectorIndexState,
        query_vector: &ValidatedMetricVector<'_>,
        params: &SearchParams,
    ) -> Result<Vec<SearchResult>, HelixDbError> {
        let (entry_point, max_layer) = match state {
            VectorIndexState::Empty => return Ok(Vec::new()),
            VectorIndexState::Populated {
                entry_point,
                max_layer,
            } => (entry_point, max_layer),
        };

        let item: Item<'_, D> = Item {
            header: D::new_header(query_vector.values()),
            vector: std::borrow::Cow::Borrowed(query_vector.values()),
        };
        let index = self.index;
        let mut entry = entry_point;
        for layer in (1..=max_layer).rev() {
            entry = index
                .search_layer_greedy(self.read, &item, entry, layer)
                .await?;
        }

        let mut stats = SearchStats::default();
        let start = index
            .layer0_start(self.read, &item, entry, &mut stats)
            .await?;
        let mut results = match start {
            Some(start) => {
                let values = query_vector.values();
                let cut = FittedCut::for_query(
                    || Ok(index.simhash_cache(values.len())?.simhasher()),
                    values,
                    start.score(),
                )?;
                index
                    .search_layer0(self.read, &item, start, params.ef(), cut, &mut stats)
                    .await?
            }
            None => Vec::new(),
        };
        index.seam().searched(stats);
        results.truncate(params.k());
        Ok(results)
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector/search.rs"]
mod tests;
