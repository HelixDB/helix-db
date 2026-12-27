//! Neighbor rows as a mutation caches them: their identity, their clean or
//! dirty state, and how a row is loaded, staged, and flushed with its
//! reverse locators.

use std::collections::BTreeSet;

use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::search::vector::distance::Distance;
use crate::search::vector::hnsw::index::VectorIndex;
use crate::search::vector::hnsw::neighbor_set::{
    NeighborDegreeLimit, NeighborDifference, NeighborSet,
};
use crate::search::vector::result::VectorEntityId;
#[cfg(test)]
use crate::search::vector::storage::ReverseSourcesForTarget;
use crate::search::vector::storage::{VectorRows, VectorWriteRows};
use crate::search::vector::MeasuredVectorTransaction;

use super::cache::MutationOpCache;
use super::presearch::SharedRow;
use super::recency::{CacheSequence, Touched};

/// Physical HNSW layer bound into one cached neighbor-row identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(in crate::search::vector) struct HnswLayer(u16);

impl HnswLayer {
    /// Wraps a layer decoded from the deployed key without changing its value.
    pub(in crate::search::vector) const fn from_deployed(layer: u16) -> Self {
        Self(layer)
    }

    /// Returns the deployed layer number.
    pub(in crate::search::vector) const fn number(self) -> u16 {
        self.0
    }
}

/// Complete identity of one operation-local neighbor row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(in crate::search::vector) struct NeighborRowId {
    pub(super) layer: HnswLayer,
    entity: VectorEntityId,
}

impl NeighborRowId {
    /// Binds one layer to the descriptor-proven node or edge identity.
    pub(in crate::search::vector) const fn new(layer: HnswLayer, entity: VectorEntityId) -> Self {
        Self { layer, entity }
    }

    /// Returns the row's physical layer.
    #[cfg(test)]
    pub(in crate::search::vector) const fn layer(self) -> HnswLayer {
        self.layer
    }

    /// Returns the row's descriptor-proven entity identity.
    #[cfg(test)]
    pub(in crate::search::vector) const fn entity(self) -> VectorEntityId {
        self.entity
    }

    /// Returns the deployed layer and local entity ID used by row storage.
    pub(in crate::search::vector) const fn storage_parts(self) -> (u16, u64) {
        let entity_id = match self.entity {
            VectorEntityId::Node(node_id) => node_id,
            VectorEntityId::Edge(edge_id) => edge_id,
        };
        (self.layer.number(), entity_id)
    }
}

/// Authoritative decoded value of one loaded neighbor row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::search::vector) enum NeighborRowValue {
    /// Storage proved that the row does not currently exist.
    KnownAbsent,
    /// Storage returned one validated canonical neighbor set.
    Present(NeighborSet),
}

/// Closed write state for one loaded neighbor row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::search::vector) enum NeighborCacheState {
    /// The current value agrees with the transaction's storage view.
    Clean { current: NeighborRowValue },
    /// The first loaded value and latest staged value are retained together.
    Dirty {
        original: NeighborRowValue,
        current: NeighborRowValue,
    },
}

/// One neighbor row with authoritative state and its recency.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::search::vector) struct CachedNeighbor {
    state: NeighborCacheState,
    last_touch: CacheSequence,
}

impl CachedNeighbor {
    /// Installs a storage-proven clean row in the operation cache.
    pub(in crate::search::vector) const fn clean(
        current: NeighborRowValue,
        last_touch: CacheSequence,
    ) -> Self {
        Self {
            state: NeighborCacheState::Clean { current },
            last_touch,
        }
    }

    /// Returns the latest authoritative value used by graph mutation.
    pub(in crate::search::vector) const fn current(&self) -> &NeighborRowValue {
        match &self.state {
            NeighborCacheState::Clean { current } | NeighborCacheState::Dirty { current, .. } => {
                current
            }
        }
    }

    /// Returns the first storage value only while a write remains pending.
    pub(in crate::search::vector) const fn original(&self) -> Option<&NeighborRowValue> {
        match &self.state {
            NeighborCacheState::Clean { .. } => None,
            NeighborCacheState::Dirty { original, .. } => Some(original),
        }
    }

    /// Returns whether this row has a pending staged value.
    pub(in crate::search::vector) const fn is_dirty(&self) -> bool {
        matches!(self.state, NeighborCacheState::Dirty { .. })
    }

    /// Stages a new value while preserving the first pre-mutation snapshot.
    pub(in crate::search::vector) fn stage(
        &mut self,
        staged: NeighborRowValue,
        last_touch: CacheSequence,
    ) {
        let previous = core::mem::replace(
            &mut self.state,
            NeighborCacheState::Clean {
                current: NeighborRowValue::KnownAbsent,
            },
        );
        self.state = match previous {
            NeighborCacheState::Clean { current } => NeighborCacheState::Dirty {
                original: current,
                current: staged,
            },
            NeighborCacheState::Dirty { original, .. } => NeighborCacheState::Dirty {
                original,
                current: staged,
            },
        };
        self.last_touch = last_touch;
    }

    /// Marks a successfully flushed row clean without changing its value.
    pub(in crate::search::vector) fn mark_flushed(&mut self) {
        let previous = core::mem::replace(
            &mut self.state,
            NeighborCacheState::Clean {
                current: NeighborRowValue::KnownAbsent,
            },
        );
        self.state = match previous {
            NeighborCacheState::Clean { current } | NeighborCacheState::Dirty { current, .. } => {
                NeighborCacheState::Clean { current }
            }
        };
    }

    /// Returns the touch that last used this row.
    pub(in crate::search::vector) const fn last_touch(&self) -> CacheSequence {
        self.last_touch
    }
}

impl Touched for CachedNeighbor {
    fn last_touch(&self) -> CacheSequence {
        self.last_touch
    }

    fn set_last_touch(&mut self, touch: CacheSequence) {
        self.last_touch = touch;
    }
}

impl<D: Distance> VectorIndex<D> {
    /// Stages one canonical layer-0 neighbor row through typed storage.
    #[cfg(test)]
    pub(in crate::search::vector) async fn store_neighbors_layer0(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        neighbors: &[NodeId],
    ) -> Result<(), HelixDbError> {
        VectorWriteRows::new(txn, self.row_keyspace()).put_layer0_neighbors(node_id, neighbors)
    }

    /// Stages one canonical upper-neighbor row through typed storage.
    #[cfg(test)]
    pub(in crate::search::vector) fn store_upper_neighbors(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        layer: u16,
        node_id: NodeId,
        neighbors: &[NodeId],
    ) -> Result<(), HelixDbError> {
        VectorWriteRows::new(txn, self.row_keyspace())
            .put_upper_neighbors(layer, node_id, neighbors)
    }

    /// Computes the exact linear reverse-locator delta between canonical rows.
    pub(in crate::search::vector) fn neighbor_deltas<'set>(
        old_neighbors: &'set NeighborSet,
        new_neighbors: &'set NeighborSet,
    ) -> Result<NeighborDifference<'set>, HelixDbError> {
        old_neighbors
            .difference(new_neighbors)
            .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))
    }

    /// Stages one cached row's transition from its baseline to its current
    /// value: the only writer of neighbor rows and their reverse locators.
    ///
    /// The baseline is the value the transaction holds for the row (the value
    /// first loaded, or the one its previous flush staged), and the
    /// transaction holds the baseline's locators. So the transition deletes
    /// the locators only the baseline links, puts those only the current
    /// value links, and puts the row, or deletes it once its current value is
    /// absent. A clean row, or one whose current value equals its baseline,
    /// stages nothing.
    pub(super) fn stage_neighbor_row_transition(
        rows: &VectorWriteRows<'_, '_>,
        row: NeighborRowId,
        cached: &CachedNeighbor,
        degree_limit: NeighborDegreeLimit,
    ) -> Result<(), HelixDbError> {
        let Some(baseline) = cached.original() else {
            return Ok(());
        };
        let current = cached.current();
        if baseline == current {
            return Ok(());
        }
        let (layer, node_id) = row.storage_parts();
        let empty = NeighborSet::empty(node_id, degree_limit);
        let [baseline_links, current_links] = [baseline, current].map(|value| match value {
            NeighborRowValue::KnownAbsent => &empty,
            NeighborRowValue::Present(neighbors) => neighbors,
        });
        let difference = Self::neighbor_deltas(baseline_links, current_links)?;
        for target_node_id in difference.removed() {
            rows.delete_reverse_locator(target_node_id, layer, node_id)?;
        }
        for target_node_id in difference.added() {
            rows.put_reverse_locator(target_node_id, layer, node_id)?;
        }
        match (layer, current) {
            (0, NeighborRowValue::Present(neighbors)) => {
                rows.put_layer0_neighbors(node_id, neighbors.as_slice())
            }
            (0, NeighborRowValue::KnownAbsent) => rows.delete_layer0_neighbors(node_id),
            (layer, NeighborRowValue::Present(neighbors)) => {
                rows.put_upper_neighbors(layer, node_id, neighbors.as_slice())
            }
            (layer, NeighborRowValue::KnownAbsent) => rows.delete_upper_neighbors(layer, node_id),
        }
    }

    /// Loads every reverse source grouped by layer for deletion repair.
    #[cfg(test)]
    pub(in crate::search::vector) async fn load_reverse_sources_for_target(
        &self,
        read: &(impl slatedb::DbReadOps + Send + Sync),
        target_node_id: NodeId,
    ) -> Result<ReverseSourcesForTarget, HelixDbError> {
        VectorRows::new(read, self.row_keyspace())
            .reverse_sources_for_target(target_node_id)
            .await
    }

    /// Loads one neighbor row into the authoritative mutation cache on demand
    /// and returns its current neighbors, borrowed from the cache.
    ///
    /// Cache absence means only “not loaded.” A storage miss is installed as
    /// `KnownAbsent` and returns no neighbors, while a present row is validated
    /// against its layer degree before use. Admission then enforces the
    /// operation cache bound, which never evicts the row just installed: it is
    /// the most recently used row, and the bound stops evicting before the
    /// last row. Callers that change the cache copy the neighbors first.
    pub(in crate::search::vector) async fn load_neighbors_for_mutation<'cache>(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        layer: u16,
        node_id: NodeId,
        mutation_cache: &'cache mut MutationOpCache<D>,
    ) -> Result<&'cache [NodeId], HelixDbError> {
        let row = MutationOpCache::<D>::node_row_id(layer, node_id);
        if !mutation_cache.contains_neighbor(row) {
            // Decided before borrowing for the return, which the planner's
            // install must not overlap.
            let load = match mutation_cache.shared_row(row) {
                SharedRow::Absent => None,
                SharedRow::Borrowed(_) => Some(None),
                SharedRow::Loaded(value) => Some(Some(value)),
            };
            match load {
                None => {}
                Some(None) => {
                    let SharedRow::Borrowed(value) = mutation_cache.shared_row(row) else {
                        unreachable!("the shared graph is fixed during an attempt");
                    };
                    return Ok(match value {
                        NeighborRowValue::KnownAbsent => &[],
                        NeighborRowValue::Present(neighbors) => neighbors.as_slice(),
                    });
                }
                Some(Some(value)) => {
                    mutation_cache.install_loaded_neighbor(row, value);
                }
            }
        }
        if mutation_cache.contains_neighbor(row) {
            mutation_cache
                .touched_neighbor(row)
                .expect("contained vector neighbor row has authoritative cache state");
            return Ok(mutation_cache.current_neighbors(row));
        }

        let loaded = if layer == 0 {
            VectorRows::new(txn, self.row_keyspace())
                .layer0_neighbor_row(node_id)
                .await?
        } else {
            self.load_upper_neighbors(txn, layer, node_id).await?
        };
        let value = match loaded {
            Some(loaded) => NeighborRowValue::Present(
                NeighborSet::try_from_deployed(node_id, mutation_cache.degree_limit(layer), loaded)
                    .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?,
            ),
            None => NeighborRowValue::KnownAbsent,
        };
        mutation_cache.install_loaded_neighbor(row, value);
        Ok(mutation_cache.current_neighbors(row))
    }

    /// Prefetches unique unloaded layer-0 rows without overwriting cached state.
    ///
    /// Both clean and dirty entries are protected. Returned rows are validated
    /// and installed as explicit present/absent states.
    pub(in crate::search::vector) async fn prefetch_layer0_neighbors_for_mutation(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_ids: &[NodeId],
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<usize, HelixDbError> {
        if node_ids.is_empty() {
            return Ok(0);
        }
        let fetch_ids = node_ids
            .iter()
            .copied()
            .filter(|node_id| {
                let row = MutationOpCache::<D>::node_row_id(0, *node_id);
                !mutation_cache.contains_neighbor(row)
            })
            .collect::<BTreeSet<_>>();
        if fetch_ids.is_empty() {
            return Ok(0);
        }

        let fetch_ids = fetch_ids.into_iter().collect::<Vec<_>>();
        let rows = VectorWriteRows::new(txn, self.row_keyspace())
            .layer0_neighbor_rows(&fetch_ids)
            .await?;
        let mut loaded_count = 0usize;
        for (node_id, maybe_row) in fetch_ids.into_iter().zip(rows) {
            let row = MutationOpCache::<D>::node_row_id(0, node_id);
            if mutation_cache.contains_neighbor(row) {
                continue;
            }
            let value = match maybe_row {
                Some(neighbors) => NeighborRowValue::Present(
                    NeighborSet::try_from_deployed(
                        node_id,
                        mutation_cache.degree_limit(0),
                        neighbors,
                    )
                    .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?,
                ),
                None => NeighborRowValue::KnownAbsent,
            };
            mutation_cache.install_loaded_neighbor(row, value);
            loaded_count = loaded_count.saturating_add(1);
        }
        Ok(loaded_count)
    }

    /// Canonicalizes algorithm output under the validated layer degree limit.
    ///
    /// Distance-ranked output is copied into the row's one exactly sized
    /// allocation and sorted into stable node-ID order there. Duplicate,
    /// self-neighbor, or excessive-degree states fail before cache or DB writes.
    pub(in crate::search::vector) fn stage_neighbors_for_mutation(
        &self,
        layer: u16,
        node_id: NodeId,
        neighbors: &[NodeId],
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<(), HelixDbError> {
        let row = MutationOpCache::<D>::node_row_id(layer, node_id);
        let mut nodes = Box::<[NodeId]>::from(neighbors);
        nodes.sort_unstable();
        let neighbors =
            NeighborSet::try_from_canonical(node_id, mutation_cache.degree_limit(layer), nodes)
                .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?;
        mutation_cache.stage_loaded_neighbor(row, NeighborRowValue::Present(neighbors))
    }

    /// Stages the row an insertion gives the inserting node at one layer.
    ///
    /// A cached row is staged over, keeping the baseline its flush diffs
    /// against: the row a preceding delete of the node staged absent, or
    /// residue the transaction still holds. An unloaded row is new by the
    /// insertion contract and staged through the cache’s private absent-row
    /// proof. Canonical validation occurs before the cache is mutated.
    pub(in crate::search::vector) fn stage_new_neighbors_for_mutation(
        &self,
        layer: u16,
        node_id: NodeId,
        neighbors: &[NodeId],
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<(), HelixDbError> {
        let row = MutationOpCache::<D>::node_row_id(layer, node_id);
        let mut nodes = Box::<[NodeId]>::from(neighbors);
        nodes.sort_unstable();
        let neighbors =
            NeighborSet::try_from_canonical(node_id, mutation_cache.degree_limit(layer), nodes)
                .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?;
        let value = NeighborRowValue::Present(neighbors);
        if mutation_cache.contains_neighbor(row) {
            mutation_cache.stage_loaded_neighbor(row, value)?;
        } else {
            let proof = mutation_cache.prove_new_neighbor_row(row)?;
            mutation_cache.stage_new_neighbor(proof, value);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "neighbor_row_tests.rs"]
mod tests;
