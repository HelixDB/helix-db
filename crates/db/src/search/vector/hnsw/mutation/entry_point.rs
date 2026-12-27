//! Index metadata and the entry-candidate rows that name every node's top
//! layer, including the repair of a stale entry point before a write.

use std::sync::Arc;

use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::search::vector::distance::Distance;
use crate::search::vector::hnsw::index::VectorIndex;
use crate::search::vector::item::Item;
use crate::search::vector::storage::{EntryCandidateLayerRow, VectorWriteRows};
use crate::search::vector::{MeasuredVectorTransaction, VectorIndexMetadata};

use super::cache::MutationOpCache;
use super::FreshVectorBuildProof;

impl<D: Distance> VectorIndex<D> {
    /// Validates and stages current-format metadata without changing its codec.
    ///
    /// Insert/delete recovery owns the surrounding measured transaction. This
    /// boundary also refuses metadata of another dimension than the handle's,
    /// so no row can subsequently be decoded under two dimensions.
    pub(in crate::search::vector) async fn update_metadata(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        metadata: &VectorIndexMetadata,
    ) -> Result<(), HelixDbError> {
        metadata.validated_state()?;
        self.require_dimension(metadata.config.dimension)?;
        VectorWriteRows::new(txn, self.row_keyspace()).put_metadata(metadata)
    }

    /// Looks up the maximum HNSW layer tracked for one entry candidate.
    ///
    /// Corrupt node-layer bytes are removed in the caller-owned transaction and
    /// represented as absence, preventing invalid persisted state from crossing
    /// into graph mutation.
    pub(in crate::search::vector) async fn get_entry_candidate_layer(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
    ) -> Result<Option<u16>, HelixDbError> {
        let rows = VectorWriteRows::new(txn, self.row_keyspace());
        match rows.entry_candidate_layer(node_id).await? {
            EntryCandidateLayerRow::Missing => Ok(None),
            EntryCandidateLayerRow::Present(layer) => Ok(Some(layer)),
            EntryCandidateLayerRow::Corrupt => {
                rows.delete_entry_candidate_node(node_id)?;
                Ok(None)
            }
        }
    }

    /// Stages the paired entry-candidate rows for one mutation.
    ///
    /// A prior sorted row is deleted when the node changed layers, keeping the
    /// node-to-layer row and highest-layer-first scan mutually consistent inside
    /// the caller-owned transaction.
    pub(in crate::search::vector) async fn upsert_entry_candidate(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        layer: u16,
    ) -> Result<(), HelixDbError> {
        let rows = VectorWriteRows::new(txn, self.row_keyspace());
        if let Some(previous_layer) = self.get_entry_candidate_layer(txn, node_id).await?
            && previous_layer != layer
        {
            rows.delete_entry_candidate_sorted(node_id, previous_layer)?;
        }
        rows.put_entry_candidate(node_id, layer)
    }

    /// Stages paired entry-candidate rows under build-owned node freshness.
    ///
    /// [`FreshVectorBuildProof`] makes a previous node-to-layer row
    /// unrepresentable at this boundary, so source backfill avoids one storage
    /// lookup for every planned insertion.
    pub(in crate::search::vector) fn stage_fresh_entry_candidate(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        layer: u16,
        _proof: FreshVectorBuildProof,
    ) -> Result<(), HelixDbError> {
        VectorWriteRows::new(txn, self.row_keyspace()).put_entry_candidate(node_id, layer)
    }

    /// Removes both deployed entry-candidate rows for one mutation target.
    pub(in crate::search::vector) async fn remove_entry_candidate(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
    ) -> Result<(), HelixDbError> {
        let rows = VectorWriteRows::new(txn, self.row_keyspace());
        if let Some(layer) = self.get_entry_candidate_layer(txn, node_id).await? {
            rows.delete_entry_candidate_sorted(node_id, layer)?;
        }
        rows.delete_entry_candidate_node(node_id)
    }

    /// Finds the highest live entry candidate while staging stale-row cleanup.
    ///
    /// The caller owns the measured transaction. Corrupt, mismatched, or
    /// payload-less candidates are pruned before a replacement is returned.
    #[cfg(test)]
    pub(in crate::search::vector) async fn find_best_entry_candidate(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
    ) -> Result<Option<(NodeId, u16)>, HelixDbError> {
        let mut mutation_cache = MutationOpCache::default();
        self.find_best_entry_candidate_cached(txn, &mut mutation_cache)
            .await
    }

    /// Finds the highest live candidate through reusable decoded-item state.
    pub(super) async fn find_best_entry_candidate_cached(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<Option<(NodeId, u16)>, HelixDbError> {
        let rows = VectorWriteRows::new(txn, self.row_keyspace());
        let mut candidates = rows.entry_candidates().await?;

        while let Some(candidate) = candidates.next().await? {
            let layer = candidate.layer();
            let node_id = candidate.node_id();
            let node_layer = match rows.entry_candidate_layer(node_id).await? {
                EntryCandidateLayerRow::Missing => None,
                EntryCandidateLayerRow::Present(node_layer) => Some(node_layer),
                EntryCandidateLayerRow::Corrupt => {
                    rows.delete_scanned_entry_candidate(&candidate)?;
                    rows.delete_entry_candidate_node(node_id)?;
                    None
                }
            };

            let Some(node_layer) = node_layer else {
                rows.delete_scanned_entry_candidate(&candidate)?;
                continue;
            };
            if node_layer != layer {
                rows.delete_scanned_entry_candidate(&candidate)?;
                continue;
            }
            if self
                .get_item_for_layer_cached(txn, 0, node_id, mutation_cache)
                .await?
                .is_some()
            {
                return Ok(Some((node_id, layer)));
            }
            rows.delete_scanned_entry_candidate(&candidate)?;
            rows.delete_entry_candidate_node(node_id)?;
        }
        Ok(None)
    }

    /// Repairs stale entry metadata before an insert or deletion mutates graph rows.
    ///
    /// Replacement selection and metadata repair are staged in the caller's
    /// transaction, so no independently visible repair state is introduced.
    pub(in crate::search::vector) async fn repair_stale_entry_point_for_write(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        metadata: &mut VectorIndexMetadata,
        operation: &'static str,
        node_id: NodeId,
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<bool, HelixDbError> {
        let Some(stale_entry_point) = metadata.entry_point else {
            return Ok(false);
        };
        if self
            .get_item_for_layer_cached(txn, 0, stale_entry_point, mutation_cache)
            .await?
            .is_some()
        {
            return Ok(false);
        }

        let old_max_layer = metadata.max_layer;
        if let Some((replacement_entry_point, replacement_layer)) = self
            .find_best_entry_candidate_cached(txn, mutation_cache)
            .await?
        {
            metadata.entry_point = Some(replacement_entry_point);
            metadata.max_layer = replacement_layer;
            self.update_metadata(txn, metadata).await?;
            tracing::warn!(
                index_name = %self.name(),
                index_id = self.id(),
                operation,
                node_id,
                stale_entry_point,
                replacement_entry_point,
                old_max_layer,
                new_max_layer = replacement_layer,
                "repaired stale vector entry point"
            );
        } else {
            metadata.entry_point = None;
            metadata.max_layer = 0;
            self.update_metadata(txn, metadata).await?;
            tracing::warn!(
                index_name = %self.name(),
                index_id = self.id(),
                operation,
                node_id,
                stale_entry_point,
                old_max_layer,
                "cleared stale vector entry point with no live replacement candidate"
            );
        }
        Ok(true)
    }

    /// Resolves a live traversal root before mutation beam expansion.
    ///
    /// Missing items fall through to the writable candidate index and return a
    /// shared item, or `None` when insertion must continue with an empty candidate
    /// set. The inserting node is never a root, even when stale metadata names
    /// it: its item is already staged, so it would be its own nearest neighbor.
    /// Any candidate cleanup remains staged in the caller's measured
    /// transaction; this method never mutates a resident snapshot.
    pub(in crate::search::vector) async fn resolve_beam_entry_point_for_insert(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        entry_point: NodeId,
        layer: u16,
        inserting_node_id: NodeId,
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<Option<(NodeId, Arc<Item<'static, D>>)>, HelixDbError> {
        if entry_point != inserting_node_id
            && let Some(item) = self
                .get_item_for_layer_cached(txn, layer, entry_point, mutation_cache)
                .await?
        {
            return Ok(Some((entry_point, item)));
        }

        if let Some((replacement_entry_point, replacement_layer)) = self
            .find_best_entry_candidate_cached(txn, mutation_cache)
            .await?
            && replacement_entry_point != entry_point
            && replacement_entry_point != inserting_node_id
            && let Some(item) = self
                .get_item_for_layer_cached(txn, layer, replacement_entry_point, mutation_cache)
                .await?
        {
            tracing::warn!(
                index_name = %self.name(),
                index_id = self.id(),
                operation = "insert_beam",
                inserting_node_id,
                traversal_layer = layer,
                stale_entry_point = entry_point,
                replacement_entry_point,
                replacement_candidate_layer = replacement_layer,
                "recovered missing HNSW traversal entry point during insert"
            );
            return Ok(Some((replacement_entry_point, item)));
        }

        tracing::warn!(
            index_name = %self.name(),
            index_id = self.id(),
            operation = "insert_beam",
            inserting_node_id,
            traversal_layer = layer,
            stale_entry_point = entry_point,
            "missing HNSW traversal entry point during insert; continuing with empty candidate set"
        );
        Ok(None)
    }
}
