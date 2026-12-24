//! A delete's graph work: staging the node's rows absent and relinking every
//! row that named it.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::search::vector::distance::Distance;
use crate::search::vector::hnsw::index::VectorIndex;
use crate::search::vector::hnsw::model::Candidate;
use crate::search::vector::hnsw::neighbor_set::select_diverse;
use crate::search::vector::item::Item;
use crate::search::vector::storage::VectorWriteRows;
use crate::search::vector::{MeasuredVectorTransaction, VectorIndexMetadata};

use super::cache::{ItemBatch, MutationOpCache, MutationScratch};
use super::neighbor_row::{CachedNeighbor, NeighborRowValue};
use super::{MutationContext, MutationDegreeLimits};

/// Relink candidates of one layer with their items, loaded once per deletion.
///
/// Every candidate maps to its item, or to `None` when it has no item at the
/// layer, so a lookup of a candidate never reads again.
pub(in crate::search::vector) struct RelinkCandidates<D: Distance> {
    layer: u16,
    items: HashMap<NodeId, Option<Arc<Item<'static, D>>>>,
}

impl<D: Distance> VectorIndex<D> {
    /// Stages the deletion of `node_id` through `mutation_cache`, returning
    /// whether it held an item.
    ///
    /// The node's neighbor rows are staged absent and every row naming it is
    /// relinked in the cache, so the caller's flush writes each of those rows
    /// with exactly its locator changes, even when a reinsertion in the same
    /// cache restores a row. Only locators naming the node that no cached
    /// row owns are deleted here. Item, SimHash, entry-candidate, and
    /// metadata rows are staged directly.
    ///
    /// Requires one locator per link: a source is found only through its
    /// link's locator or the node's own rows, so a link without a locator
    /// from a source the node does not link back survives the delete. A
    /// reinsertion of the node in the same cache then searches through it
    /// back to the node, which the search skips, and the link names the node
    /// again; otherwise the link dangles. Released versions v3.1.0 through
    /// v3.4.2 (Docker images through v0.0.9) left links without locators on
    /// re-embeddings, and nothing here repairs them.
    pub(in crate::search::vector) async fn stage_delete_with_metadata(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        metadata: &mut VectorIndexMetadata,
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<bool, HelixDbError> {
        // Borrowed for the deletion; a failed one drops it like `insert_hnsw`.
        let mut scratch = core::mem::take(&mut mutation_cache.scratch);
        let item_existed = self
            .get_item_for_layer_cached(txn, 0, node_id, mutation_cache)
            .await?
            .is_some();

        self.repair_stale_entry_point_for_write(txn, metadata, "delete", node_id, mutation_cache)
            .await?;

        let node_max_layer = self
            .get_node_max_layer_cached(txn, node_id, metadata, mutation_cache)
            .await?;
        let degree_limits = MutationDegreeLimits::try_from_metadata(metadata)?;
        let maximum_upper_connections = degree_limits.upper.get();
        let maximum_layer0_connections = degree_limits.layer0.get();
        let rows = VectorWriteRows::new(txn, self.row_keyspace());
        let reverse_sources = rows.reverse_sources_for_target(node_id).await?;
        let mut layers_to_process = (0..=node_max_layer).collect::<BTreeSet<_>>();
        layers_to_process.extend(reverse_sources.sources_by_layer().keys().copied());

        // The node's own rows and every row naming it change only in the
        // cache, whose flush stages each row with its locators. A locator
        // deleted here instead would stay deleted when a relink, or the
        // node's reinsertion, restores its row to the baseline: that row then
        // flushes nothing and keeps the link without its locator.
        for layer in layers_to_process.iter().rev().copied() {
            let maximum_neighbors = if layer == 0 {
                maximum_layer0_connections
            } else {
                maximum_upper_connections
            };
            self.delete_from_layer(
                &mut MutationContext {
                    txn,
                    cache: mutation_cache,
                    scratch: &mut scratch,
                },
                node_id,
                layer,
                maximum_neighbors,
                reverse_sources.sources_at(layer),
            )
            .await?;
            // Staging needs the row loaded. `delete_from_layer` read it, so
            // this is a cache hit.
            self.load_neighbors_for_mutation(txn, layer, node_id, mutation_cache)
                .await?;
            mutation_cache.stage_loaded_neighbor(
                MutationOpCache::<D>::node_row_id(layer, node_id),
                NeighborRowValue::KnownAbsent,
            )?;
        }
        // `delete_from_layer` removed the node from every source row, so a
        // source whose baseline still links it owns that locator until its
        // flush. Every other locator naming the node is residue no flush
        // owns: its source never linked the node.
        rows.delete_reverse_sources(&reverse_sources, |layer, source| {
            mutation_cache.baseline_links(MutationOpCache::<D>::node_row_id(layer, source), node_id)
        })?;

        let (canonical_key, _) = self
            .resolve_canonical_vector_key_cached(
                txn,
                node_id,
                mutation_cache,
                "deleting canonical vector payload",
            )
            .await?;
        if let Some(canonical_key) = canonical_key {
            if self.simhash_directory_enabled() {
                rows.delete_simhash_directory_entry(&canonical_key)?;
            }
            rows.delete_canonical_vector(&canonical_key)?;
        }

        rows.delete_upper_vector(node_id)?;
        rows.delete_simhash(node_id)?;
        self.remove_entry_candidate(txn, node_id).await?;
        mutation_cache.invalidate_items(node_id);
        mutation_cache.invalidate_simhash(node_id);
        mutation_cache.put_simhash(node_id, None);
        for layer in layers_to_process {
            mutation_cache.put_item(layer, node_id, None, 0);
        }

        if item_existed {
            // Pre-V2 point inserts did not maintain this advisory count, so a
            // legacy physical index can legitimately report zero while rows
            // remain. Saturation preserves compatibility; new V2 generations
            // start exact and therefore remain exact.
            metadata.count = metadata.count.saturating_sub(1);
        }
        if metadata.entry_point == Some(node_id) {
            if let Some((new_entry, new_max_layer)) = self
                .find_best_entry_candidate_cached(txn, mutation_cache)
                .await?
            {
                metadata.entry_point = Some(new_entry);
                metadata.max_layer = new_max_layer;
            } else {
                metadata.entry_point = None;
                metadata.max_layer = 0;
            }
        }
        if item_existed {
            self.update_metadata(txn, metadata).await?;
        }

        mutation_cache.scratch = scratch;
        Ok(item_existed)
    }

    /// Finds the highest layer containing a node for unit tests.
    #[cfg(test)]
    pub(in crate::search::vector) async fn get_node_max_layer(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        metadata: &VectorIndexMetadata,
    ) -> Result<u16, HelixDbError> {
        let mut mutation_cache = MutationOpCache::default();
        self.get_node_max_layer_cached(txn, node_id, metadata, &mut mutation_cache)
            .await
    }

    /// Resolves a deletion layer through reusable neighbor rows.
    async fn get_node_max_layer_cached(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        node_id: NodeId,
        metadata: &VectorIndexMetadata,
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<u16, HelixDbError> {
        let Some(candidate_layer) = self.get_entry_candidate_layer(txn, node_id).await? else {
            for layer in (1..=metadata.max_layer).rev() {
                self.load_neighbors_for_mutation(txn, layer, node_id, mutation_cache)
                    .await?;
                let row = MutationOpCache::<D>::node_row_id(layer, node_id);
                if matches!(
                    mutation_cache.neighbor(row).map(CachedNeighbor::current),
                    Some(NeighborRowValue::Present(_))
                ) {
                    return Ok(layer);
                }
            }
            return Ok(0);
        };
        Ok(candidate_layer)
    }

    /// Removes one node from a layer and relinks every affected source.
    ///
    /// Outgoing neighbors and reverse-locator-only sources are combined so
    /// asymmetric residue is repaired rather than skipped. The deleted node is
    /// removed first, then candidates are collected from the remaining local
    /// neighborhoods before Algorithm 2 relinking is staged.
    pub(in crate::search::vector) async fn delete_from_layer(
        &self,
        cx: &mut MutationContext<'_, '_, D>,
        node_id: NodeId,
        layer: u16,
        maximum_neighbors: usize,
        extra_sources: &[NodeId],
    ) -> Result<Vec<NodeId>, HelixDbError> {
        let txn = cx.txn;
        let mutation_cache = &mut *cx.cache;
        let scratch = &mut *cx.scratch;
        let outgoing_neighbors = self
            .load_neighbors_for_mutation(txn, layer, node_id, mutation_cache)
            .await?
            .to_vec();
        let mandatory_relink = outgoing_neighbors
            .iter()
            .copied()
            .filter(|neighbor_id| *neighbor_id != node_id)
            .collect::<BTreeSet<_>>();
        let mut affected_sources = mandatory_relink.clone();
        affected_sources.extend(
            extra_sources
                .iter()
                .copied()
                .filter(|source_id| *source_id != node_id),
        );
        if affected_sources.is_empty() {
            return Ok(outgoing_neighbors);
        }

        let mut relink_sources = mandatory_relink;
        for neighbor_id in affected_sources {
            if self
                .remove_edge_from_neighbor(txn, layer, neighbor_id, node_id, mutation_cache)
                .await?
            {
                relink_sources.insert(neighbor_id);
            }
        }
        if relink_sources.is_empty() {
            return Ok(outgoing_neighbors);
        }
        let relink_sources = relink_sources.into_iter().collect::<Vec<_>>();
        let mut candidates = relink_sources
            .iter()
            .copied()
            .filter(|candidate| *candidate != node_id)
            .collect::<HashSet<_>>();
        for &neighbor_id in &relink_sources {
            let neighbors = self
                .load_neighbors_for_mutation(txn, layer, neighbor_id, mutation_cache)
                .await?;
            candidates.extend(
                neighbors
                    .iter()
                    .copied()
                    .filter(|candidate| *candidate != node_id && *candidate != neighbor_id),
            );
        }
        // A source without an item relinks nothing, so candidates are read
        // only once some source can use them.
        self.get_items_for_layer_cached_batch(
            txn,
            layer,
            &relink_sources,
            mutation_cache,
            &mut scratch.items,
        )
        .await?;
        if scratch.items.is_empty() {
            return Ok(outgoing_neighbors);
        }
        let candidates = self
            .load_relink_candidates(txn, layer, &candidates, mutation_cache)
            .await?;
        for &neighbor_id in &relink_sources {
            self.relink_neighbor(
                txn,
                neighbor_id,
                &candidates,
                maximum_neighbors,
                mutation_cache,
                scratch,
            )
            .await?;
        }
        Ok(outgoing_neighbors)
    }

    /// Loads every relink candidate of one layer with a single batched read.
    ///
    /// Each deletion relinks ~M sources against the same candidates, so one
    /// load replaces a cache lookup per source and candidate pair.
    pub(in crate::search::vector) async fn load_relink_candidates(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        layer: u16,
        candidates: &HashSet<NodeId>,
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<RelinkCandidates<D>, HelixDbError> {
        let node_ids = candidates.iter().copied().collect::<Vec<_>>();
        let mut loaded = ItemBatch::default();
        self.get_items_for_layer_cached_batch(txn, layer, &node_ids, mutation_cache, &mut loaded)
            .await?;
        Ok(RelinkCandidates {
            layer,
            items: node_ids.into_iter().zip(loaded.found).collect(),
        })
    }

    /// Returns a candidate's hydrated item, reading through the mutation cache
    /// only for nodes outside the candidate set.
    async fn relink_item(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        candidates: &RelinkCandidates<D>,
        node_id: NodeId,
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<Option<Arc<Item<'static, D>>>, HelixDbError> {
        let Some(item) = candidates.items.get(&node_id) else {
            return self
                .get_item_for_layer_cached(txn, candidates.layer, node_id, mutation_cache)
                .await;
        };
        Ok(item.clone())
    }

    /// Removes one reciprocal reference and stages the row only when changed.
    pub(in crate::search::vector) async fn remove_edge_from_neighbor(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        layer: u16,
        neighbor_id: NodeId,
        node_to_remove: NodeId,
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<bool, HelixDbError> {
        self.load_neighbors_for_mutation(txn, layer, neighbor_id, mutation_cache)
            .await?;
        mutation_cache.unlink_loaded_neighbor(
            MutationOpCache::<D>::node_row_id(layer, neighbor_id),
            node_to_remove,
        )
    }

    /// Relinks one affected source after a node is removed from an HNSW layer.
    ///
    /// Algorithm 2 candidates are ranked against the source vector, merged with
    /// retained neighbors, diversity-pruned to the layer degree, and staged.
    /// Every newly selected connection is then inserted and independently
    /// pruned on the reciprocal row before the operation-level flush.
    ///
    /// Copies of the source all tie as its nearest candidates, and every
    /// source of a deletion among them would pick the same few. Their rows
    /// would drop the copies they hold for the sources, and with one-way
    /// links a large group of copies falls apart. So on layer 0:
    ///
    /// - A copy of the source takes a new link only while its row has room.
    /// - A pruned row keeps a copy of its owner that it linked before, as
    ///   [`Self::keep_linked_copies`] states.
    pub(in crate::search::vector) async fn relink_neighbor(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        neighbor_id: NodeId,
        candidates: &RelinkCandidates<D>,
        maximum_neighbors: usize,
        mutation_cache: &mut MutationOpCache<D>,
        scratch: &mut MutationScratch<D>,
    ) -> Result<(), HelixDbError> {
        let MutationScratch {
            neighbors: old_neighbors,
            node_ids: current_neighbors,
            frontier: reverse_neighbors,
            ranked: distances,
            scored: items,
            ..
        } = scratch;
        let layer = candidates.layer;
        let Some(neighbor_item) = self
            .relink_item(txn, candidates, neighbor_id, mutation_cache)
            .await?
        else {
            return Ok(());
        };
        old_neighbors.clear();
        old_neighbors.extend_from_slice(
            self.load_neighbors_for_mutation(txn, layer, neighbor_id, mutation_cache)
                .await?,
        );
        current_neighbors.clear();
        current_neighbors.extend_from_slice(old_neighbors);
        let copy_distance = D::distance(neighbor_item.as_ref(), neighbor_item.as_ref());
        let new_copies = &mut *reverse_neighbors;
        distances.clear();
        new_copies.clear();
        for (candidate_id, item) in &candidates.items {
            let Some(item) = item.as_ref().filter(|_| *candidate_id != neighbor_id) else {
                continue;
            };
            let distance = D::distance(neighbor_item.as_ref(), item.as_ref());
            if layer == 0 && distance <= copy_distance && !old_neighbors.contains(candidate_id) {
                new_copies.push(*candidate_id);
            }
            distances.push(Candidate::try_new(*candidate_id, distance)?);
        }
        if !new_copies.is_empty() {
            self.prefetch_layer0_neighbors_for_mutation(txn, new_copies, mutation_cache)
                .await?;
            distances.retain(|candidate| {
                let row = MutationOpCache::<D>::node_row_id(0, candidate.node_id);
                candidate.score() > copy_distance
                    || old_neighbors.contains(&candidate.node_id)
                    || mutation_cache.current_neighbors(row).len() < maximum_neighbors
            });
        }
        // Candidates have distinct node IDs and `Candidate` orders by distance
        // then node ID, so the partitioned prefix holds exactly the nearest
        // `maximum_neighbors` a full sort would keep.
        if distances.len() > maximum_neighbors {
            distances.select_nth_unstable(maximum_neighbors);
            distances.truncate(maximum_neighbors);
        }
        distances.sort_unstable();
        for candidate in distances.iter() {
            if !current_neighbors.contains(&candidate.node_id) {
                current_neighbors.push(candidate.node_id);
            }
        }

        let mut selected = None;
        if current_neighbors.len() > maximum_neighbors {
            distances.clear();
            items.clear();
            for &node_id in current_neighbors.iter() {
                let Some(item) = self
                    .relink_item(txn, candidates, node_id, mutation_cache)
                    .await?
                else {
                    continue;
                };
                distances.push(Candidate::try_new(
                    node_id,
                    D::distance(neighbor_item.as_ref(), item.as_ref()),
                )?);
                items.insert(node_id, item);
            }
            // Current neighbors are unique, so an unstable sort orders them
            // exactly as a stable one would.
            distances.sort_unstable();
            let mut kept = select_diverse(
                neighbor_item.as_ref(),
                distances
                    .iter()
                    .map(|&candidate| (candidate, items.get(&candidate.node_id).map(Arc::as_ref))),
                maximum_neighbors,
            )?;
            if layer == 0 {
                self.keep_linked_copies(
                    txn,
                    old_neighbors,
                    distances,
                    copy_distance,
                    &mut kept,
                    mutation_cache,
                )
                .await?;
            }
            selected = Some(kept);
        }
        let current_neighbors = selected.as_deref().unwrap_or(current_neighbors.as_slice());

        self.stage_neighbors_for_mutation(layer, neighbor_id, current_neighbors, mutation_cache)?;
        for &new_neighbor_id in current_neighbors {
            if old_neighbors.contains(&new_neighbor_id) {
                continue;
            }
            reverse_neighbors.clear();
            reverse_neighbors.extend_from_slice(
                self.load_neighbors_for_mutation(txn, layer, new_neighbor_id, mutation_cache)
                    .await?,
            );
            if reverse_neighbors.contains(&neighbor_id) {
                continue;
            }
            reverse_neighbors.push(neighbor_id);
            let mut reverse_selected = None;
            if reverse_neighbors.len() > maximum_neighbors
                && let Some(reverse_item) = self
                    .relink_item(txn, candidates, new_neighbor_id, mutation_cache)
                    .await?
            {
                distances.clear();
                items.clear();
                for &node_id in reverse_neighbors.iter() {
                    let Some(item) = self
                        .relink_item(txn, candidates, node_id, mutation_cache)
                        .await?
                    else {
                        continue;
                    };
                    distances.push(Candidate::try_new(
                        node_id,
                        D::distance(reverse_item.as_ref(), item.as_ref()),
                    )?);
                    items.insert(node_id, item);
                }
                // The pushed source is not yet a reverse neighbor, so they
                // stay unique and an unstable sort is exact.
                distances.sort_unstable();
                let mut kept = select_diverse(
                    reverse_item.as_ref(),
                    distances.iter().map(|&candidate| {
                        (candidate, items.get(&candidate.node_id).map(Arc::as_ref))
                    }),
                    maximum_neighbors,
                )?;
                if layer == 0 {
                    let (_, linked) = reverse_neighbors
                        .split_last()
                        .expect("the source was just pushed");
                    self.keep_linked_copies(
                        txn,
                        linked,
                        distances,
                        D::distance(reverse_item.as_ref(), reverse_item.as_ref()),
                        &mut kept,
                        mutation_cache,
                    )
                    .await?;
                }
                reverse_selected = Some(kept);
            }
            self.stage_neighbors_for_mutation(
                layer,
                new_neighbor_id,
                reverse_selected
                    .as_deref()
                    .unwrap_or(reverse_neighbors.as_slice()),
                mutation_cache,
            )?;
        }
        Ok(())
    }

    /// Puts copies of a layer-0 row's owner back into `kept`, the selection
    /// that prunes the row.
    ///
    /// `linked` holds the neighbors the row had before the relink, and
    /// `ranked` all it chose from, nearest first; the copies are those within
    /// `copy_distance`. A linked copy that `kept` left out returns unless a
    /// kept neighbor links it and so still leads to it. A neighbor the row did
    /// not have before makes way, the last selected first.
    async fn keep_linked_copies(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        linked: &[NodeId],
        ranked: &[Candidate],
        copy_distance: f32,
        kept: &mut [NodeId],
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<(), HelixDbError> {
        // Imperative: each step awaits rows and reads what the last one kept.
        for &Candidate { node_id: copy, .. } in ranked
            .iter()
            .take_while(|candidate| candidate.score() <= copy_distance)
        {
            if kept.contains(&copy) || !linked.contains(&copy) {
                continue;
            }
            self.prefetch_layer0_neighbors_for_mutation(txn, kept, mutation_cache)
                .await?;
            let led_to = kept.iter().any(|neighbor| {
                mutation_cache
                    .current_neighbors(MutationOpCache::<D>::node_row_id(0, *neighbor))
                    .contains(&copy)
            });
            if !led_to && let Some(new) = kept.iter_mut().rev().find(|node| !linked.contains(node))
            {
                *new = copy;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "relink_tests.rs"]
mod relink_tests;
