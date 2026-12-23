//! An insert's graph work: its prologue, the descent from the entry point,
//! the beam and greedy searches, neighbor selection, and reciprocal linking.

use std::cmp::Reverse;
use std::sync::Arc;

use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::search::vector::distance::Distance;
use crate::search::vector::hnsw::index::VectorIndex;
use crate::search::vector::hnsw::model::Candidate;
use crate::search::vector::hnsw::neighbor_set::select_diverse;
use crate::search::vector::item::Item;
use crate::search::vector::seam;
use crate::search::vector::storage::{EntryCandidateLayerRow, VectorWriteRows};
use crate::search::vector::{
    encode_item, MeasuredVectorTransaction, VectorIndexMetadata, VectorIndexState,
};

use super::cache::{MutationOpCache, MutationScratch};
use super::{
    InsertQuery, MutationContext, MutationDegreeLimits, NodeInsert, PopulatedHnswInsertion,
    VectorInsertContract,
};

const LAYER0_NEIGHBOR_PREFETCH_MAX_PER_STEP: usize = 2;
const LAYER0_NEIGHBOR_PREFETCH_MIN_TARGETS: usize = 2;
const LAYER0_NEIGHBOR_PREFETCH_MAX_PER_MUTATION: usize = 8;

/// The layers an insert searches, from the top of the graph down, for a node
/// on layers `0..=node_layer` of a graph whose top layer is `top_layer`.
///
/// The serial insert, its pre-search workers, and the bulk build all descend
/// by this schedule, on `u16` and `u8` layers. A node on layer 0 of a graph
/// three layers high walks layers 3 and 2 greedily, finds its seeds on
/// layer 1, and joins layer 0.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::search::vector) struct InsertDescent<L> {
    node_layer: L,
    top_layer: L,
}

impl<L> InsertDescent<L>
where
    L: Copy + Ord + From<u8>,
    core::ops::RangeInclusive<L>: DoubleEndedIterator<Item = L>,
{
    pub(in crate::search::vector) const fn new(node_layer: L, top_layer: L) -> Self {
        Self {
            node_layer,
            top_layer,
        }
    }

    /// Layers walked greedily to one node, top first: every layer above both
    /// the node's top layer and layer 1.
    pub(in crate::search::vector) fn greedy_layers(self) -> impl Iterator<Item = L> {
        let floor = self.node_layer.max(L::from(1));
        (floor..=self.top_layer)
            .rev()
            .take_while(move |layer| *layer > floor)
    }

    /// Whether a beam on layer 1 finds the first joined layer's seeds, as for
    /// a node on layer 0 alone below an upper layer.
    pub(in crate::search::vector) fn seeds_from_layer_one(self) -> bool {
        self.node_layer == L::from(0) && self.top_layer > L::from(0)
    }

    /// The highest layer the node joins that the graph already has.
    pub(in crate::search::vector) fn top_joined_layer(self) -> L {
        self.node_layer.min(self.top_layer)
    }

    /// Layers the node joins that the graph already has, top first, each
    /// searched with a beam.
    pub(in crate::search::vector) fn joined_layers(
        self,
    ) -> core::iter::Rev<core::ops::RangeInclusive<L>> {
        (L::from(0)..=self.top_joined_layer()).rev()
    }
}

/// Replaces `targets` with the nearest unloaded layer-0 rows of
/// `newly_admitted_neighbors` within a mutation read budget, ranking them in
/// the caller's reusable `ranked` buffer.
///
/// Mutation prefetch consults the authoritative neighbor-row ADT, so a dirty,
/// clean-present, or clean-absent entry is never overwritten by speculative I/O.
/// Ranking is by distance, then node ID. Admitted neighbors are unique, so an
/// unstable sort orders them exactly as a stable one would, without the
/// stable sort's temporary allocation; a repeated node is skipped by scanning
/// the at most [`LAYER0_NEIGHBOR_PREFETCH_MAX_PER_STEP`] targets.
pub(in crate::search::vector) fn select_layer0_neighbor_prefetch_targets<D: Distance>(
    newly_admitted_neighbors: &[(NodeId, f32)],
    mutation_cache: &MutationOpCache<D>,
    remaining_prefetch_budget: usize,
    ranked: &mut Vec<(NodeId, f32)>,
    targets: &mut Vec<NodeId>,
) {
    targets.clear();
    if newly_admitted_neighbors.len() < LAYER0_NEIGHBOR_PREFETCH_MIN_TARGETS
        || remaining_prefetch_budget == 0
    {
        return;
    }

    let target_limit = LAYER0_NEIGHBOR_PREFETCH_MAX_PER_STEP.min(remaining_prefetch_budget);
    ranked.clear();
    ranked.extend_from_slice(newly_admitted_neighbors);
    ranked.sort_unstable_by(|(left_id, left_dist), (right_id, right_dist)| {
        left_dist
            .partial_cmp(right_dist)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| left_id.cmp(right_id))
    });

    for &(node_id, _) in ranked.iter() {
        let row = MutationOpCache::<D>::node_row_id(0, node_id);
        if targets.contains(&node_id) || mutation_cache.serves_neighbor(row) {
            continue;
        }
        targets.push(node_id);
        if targets.len() >= target_limit {
            break;
        }
    }
}

impl<D: Distance> VectorIndex<D> {
    /// Inserts `node_id`, first deleting an existing node under
    /// [`VectorInsertContract::Upsert`].
    ///
    /// An upsert that replays the node's exact state stages nothing. That
    /// means the node holds `vector` byte for byte (`-0.0` never matches
    /// `0.0`) and its entry-candidate row records `selected_layer`. Deleting
    /// and reinserting it would restage the same item rows, so the node keeps
    /// its links: no row or SimHash is written and no cache entry is
    /// invalidated. A random layer (`None`) and a missing or corrupt
    /// entry-candidate row always take the full path.
    pub(super) async fn insert_with_mutation_cache(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        insert: NodeInsert<'_>,
        metadata: &mut VectorIndexMetadata,
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<(), HelixDbError> {
        let NodeInsert {
            node_id,
            vector,
            contract,
            selected_layer,
            exact_replay,
        } = insert;
        if matches!(contract, VectorInsertContract::Upsert)
            && let Some(existing) = self
                .get_item_for_layer_cached(txn, 0, node_id, mutation_cache)
                .await?
        {
            if let Some(layer) = selected_layer
                && exact_replay == seam::ExactReplay::Keep
                && existing.vector.as_bytes() == vector.values().as_bytes()
                && VectorWriteRows::new(txn, self.row_keyspace())
                    .entry_candidate_layer(node_id)
                    .await?
                    == EntryCandidateLayerRow::Present(layer)
            {
                return Ok(());
            }
            let _ = self
                .stage_delete_with_metadata(txn, node_id, metadata, mutation_cache)
                .await?;
        }

        let item = Item::<D> {
            header: D::new_header(vector.values()),
            vector: std::borrow::Cow::Borrowed(vector.values()),
        };

        let simhash_cache = self.simhash_cache(metadata.config.dimension)?;
        let simhash = simhash_cache.compute_and_cache_measured(txn, node_id, vector)?;
        mutation_cache.put_simhash(node_id, Some(simhash));

        let node_layer =
            selected_layer.unwrap_or_else(|| self.select_mutation_layer(metadata.config.ml));
        let canonical_key = self.canonical_vector_key_from_simhash(node_id, simhash);
        let encoded_item = encode_item(&item);
        let encoded_item_bytes = encoded_item.len();
        let rows = VectorWriteRows::new(txn, self.row_keyspace());

        if node_layer > 0 {
            rows.put_canonical_vector(&canonical_key, encoded_item.clone())?;
            rows.put_upper_vector(node_id, encoded_item)?;
        } else {
            rows.put_canonical_vector(&canonical_key, encoded_item)?;
        }
        if self.simhash_directory_enabled() {
            rows.put_simhash_directory_entry(&canonical_key)?;
        }
        let retained_item = Arc::new(item.clone().into_owned());
        mutation_cache.invalidate_items(node_id);
        for layer in 0..=node_layer {
            mutation_cache.put_item(
                layer,
                node_id,
                Some(Arc::clone(&retained_item)),
                encoded_item_bytes,
            );
        }

        self.repair_stale_entry_point_for_write(txn, metadata, "insert", node_id, mutation_cache)
            .await?;

        let VectorIndexState::Populated {
            entry_point,
            max_layer: previous_max_layer,
        } = metadata.validated_state()?
        else {
            metadata.entry_point = Some(node_id);
            metadata.max_layer = node_layer;
            metadata.count = 1;

            for layer in 0..=node_layer {
                self.stage_new_neighbors_for_mutation(layer, node_id, &[], mutation_cache)?;
            }
            match contract {
                VectorInsertContract::Upsert => {
                    self.upsert_entry_candidate(txn, node_id, node_layer)
                        .await?;
                }
                VectorInsertContract::ProvenFresh(proof) => {
                    self.stage_fresh_entry_candidate(txn, node_id, node_layer, proof)?;
                }
            }
            self.update_metadata(txn, metadata).await?;
            return Ok(());
        };

        self.insert_hnsw(
            txn,
            PopulatedHnswInsertion {
                node_id,
                item: &item,
                node_layer,
                entry_point,
                metadata,
            },
            mutation_cache,
        )
        .await?;
        match contract {
            VectorInsertContract::Upsert => {
                self.upsert_entry_candidate(txn, node_id, node_layer)
                    .await?;
            }
            VectorInsertContract::ProvenFresh(proof) => {
                self.stage_fresh_entry_candidate(txn, node_id, node_layer, proof)?;
            }
        }

        metadata.count = metadata.count.checked_add(1).ok_or_else(|| {
            HelixDbError::InvariantViolation(format!(
                "vector index '{}' count overflowed during insert",
                self.name()
            ))
        })?;
        if node_layer > previous_max_layer {
            metadata.entry_point = Some(node_id);
            metadata.max_layer = node_layer;
        }
        self.update_metadata(txn, metadata).await?;

        Ok(())
    }

    /// Inserts one row into an already-populated, validated HNSW graph.
    ///
    /// The caller supplies metadata whose populated state yielded `entry_point`.
    /// This operation owns traversal, bounded neighbor selection, reciprocal-link
    /// staging, and the final cache flush, while typed storage owns row encoding.
    /// It borrows the cache's [`MutationScratch`] for its duration; a failed
    /// insert drops it, and the next mutation starts with empty buffers.
    pub(super) async fn insert_hnsw(
        &self,
        txn: &MeasuredVectorTransaction<'_>,
        insertion: PopulatedHnswInsertion<'_, '_, D>,
        mutation_cache: &mut MutationOpCache<D>,
    ) -> Result<(), HelixDbError> {
        let mut scratch = core::mem::take(&mut mutation_cache.scratch);
        let PopulatedHnswInsertion {
            node_id,
            item,
            node_layer,
            entry_point,
            metadata,
        } = insertion;
        let old_max_layer = metadata.max_layer;
        let degree_limits = MutationDegreeLimits::try_from_metadata(metadata)?;
        let query = InsertQuery { node_id, item };
        let descent = InsertDescent::new(node_layer, old_max_layer);
        let mut cx = MutationContext {
            txn,
            cache: &mut *mutation_cache,
            scratch: &mut scratch,
        };
        let mut seeds = self
            .insert_seeds(&mut cx, query, entry_point, descent, degree_limits)
            .await?;
        for layer in descent.joined_layers() {
            let candidates = self
                .search_joined_layer(
                    &mut cx,
                    query,
                    &mut seeds,
                    layer,
                    degree_limits,
                    metadata.config.ef_construction,
                )
                .await?;
            let maximum_neighbors = if layer == 0 {
                degree_limits.layer0.get()
            } else {
                degree_limits.upper.get()
            };
            let neighbors = self
                .select_neighbors_heuristic(&mut cx, item, &candidates, maximum_neighbors, layer)
                .await?;

            self.stage_new_neighbors_for_mutation(layer, node_id, &neighbors, cx.cache)?;
            for neighbor_id in neighbors {
                self.add_bidirectional_link(&mut cx, layer, query, neighbor_id, maximum_neighbors)
                    .await?;
            }
            if layer == 0 {
                self.link_refused_node(&mut cx, node_id, &candidates, maximum_neighbors)
                    .await?;
            }
        }

        if node_layer > old_max_layer {
            for layer in old_max_layer + 1..=node_layer {
                self.stage_new_neighbors_for_mutation(layer, node_id, &[], mutation_cache)?;
            }
        }

        mutation_cache.scratch = scratch;
        Ok(())
    }

    /// Walks an insert of `query` from `entry_point` down to the first layer
    /// it joins, returning the nodes that layer's beam begins from.
    ///
    /// The greedy walk down every layer above the node's layers and above
    /// layer 1 ends at one node ([`InsertDescent::greedy_layers`]). A node on
    /// layer 0 alone then begins from every node a beam
    /// [`MutationDegreeLimits::seed_width`] wide finds on layer 1 from there,
    /// or from that one node when the beam finds none. The planner and every
    /// pre-search worker descend through this, so a worker's distances are
    /// the ones the planner's insert asks for.
    pub(super) async fn insert_seeds(
        &self,
        cx: &mut MutationContext<'_, '_, D>,
        query: InsertQuery<'_, D>,
        entry_point: NodeId,
        descent: InsertDescent<u16>,
        degree_limits: MutationDegreeLimits,
    ) -> Result<Vec<NodeId>, HelixDbError> {
        let mut current = entry_point;
        for layer in descent.greedy_layers() {
            current = self
                .search_layer_greedy_for_mutation(cx, query, current, layer)
                .await?;
        }
        let mut seeds = vec![current];
        if descent.seeds_from_layer_one() {
            let found = self
                .search_layer_beam(cx, query, &seeds, 1, degree_limits.seed_width())
                .await?;
            if !found.is_empty() {
                seeds = found.iter().map(|candidate| candidate.node_id).collect();
            }
        }
        Ok(seeds)
    }

    /// Searches `layer`, one an insert of `query` joins, with a beam from
    /// `seeds`, returning its candidates nearest first.
    ///
    /// `seeds` keeps the nearest [`MutationDegreeLimits::seed_width`]
    /// candidates, where the layer below begins, or stays as it is when the
    /// beam finds none.
    pub(super) async fn search_joined_layer(
        &self,
        cx: &mut MutationContext<'_, '_, D>,
        query: InsertQuery<'_, D>,
        seeds: &mut Vec<NodeId>,
        layer: u16,
        degree_limits: MutationDegreeLimits,
        ef_construction: usize,
    ) -> Result<Vec<Candidate>, HelixDbError> {
        let ef = degree_limits.search_width(layer, ef_construction);
        let candidates = self.search_layer_beam(cx, query, seeds, layer, ef).await?;
        if !candidates.is_empty() {
            seeds.clear();
            seeds.extend(
                candidates
                    .iter()
                    .take(degree_limits.seed_width())
                    .map(|candidate| candidate.node_id),
            );
        }
        Ok(candidates)
    }

    /// Searches one HNSW layer while constructing or repairing a mutation.
    ///
    /// Unlike read-only greedy traversal, this beam consults the operation-local
    /// neighbor/item cache so staged rows are authoritative and speculative
    /// layer-0 reads remain bounded. The beam starts from `entry_points` in
    /// order: a missing first entry point is resolved through the write-side
    /// recovery contract before expansion begins, and a later one without an
    /// item on `layer` is skipped.
    ///
    /// `inserting_node_id` is never a candidate. Its item is staged before the
    /// search, and a row may still link it: a link released versions left
    /// without a reverse locator outlives the node's delete (see
    /// [`Self::stage_delete_with_metadata`]). Admitting it would select the
    /// node as its own neighbor.
    pub(in crate::search::vector) async fn search_layer_beam(
        &self,
        cx: &mut MutationContext<'_, '_, D>,
        query: InsertQuery<'_, D>,
        entry_points: &[NodeId],
        layer: u16,
        ef: usize,
    ) -> Result<Vec<Candidate>, HelixDbError> {
        let txn = cx.txn;
        let mutation_cache = &mut *cx.cache;
        let scratch = &mut *cx.scratch;
        let InsertQuery {
            node_id: inserting_node_id,
            item: query,
        } = query;
        let Some((&entry_point, later_entry_points)) = entry_points.split_first() else {
            return Err(HelixDbError::InvariantViolation(
                "an insert beam starts from at least one node".to_string(),
            ));
        };
        let MutationScratch {
            visited,
            beam: candidates,
            nearest: w,
            frontier,
            admitted: newly_admitted_neighbors,
            prefetch_ranked,
            prefetch: prefetch_targets,
            items: neighbor_items,
            unscored,
            beam_distances,
            ..
        } = scratch;
        visited.clear();
        candidates.clear();
        w.clear();
        let mut remaining_layer0_neighbor_prefetch_budget = if layer == 0 {
            LAYER0_NEIGHBOR_PREFETCH_MAX_PER_MUTATION
        } else {
            0
        };

        let Some((resolved_entry_point, entry_item)) = self
            .resolve_beam_entry_point_for_insert(
                txn,
                entry_point,
                layer,
                inserting_node_id,
                mutation_cache,
            )
            .await?
        else {
            return Ok(Vec::new());
        };
        visited.insert(inserting_node_id);
        let entry_distance = D::distance(query, entry_item.as_ref());
        candidates.push(Reverse(Candidate::try_new(
            resolved_entry_point,
            entry_distance,
        )?));
        w.push(Candidate::try_new(resolved_entry_point, entry_distance)?);
        visited.insert(resolved_entry_point);
        unscored.clear();
        unscored.extend(
            later_entry_points
                .iter()
                .copied()
                .filter(|entry_point| visited.insert(*entry_point)),
        );
        self.get_items_for_layer_cached_batch(txn, layer, unscored, mutation_cache, neighbor_items)
            .await?;
        for (&entry_point, entry_item) in unscored.iter().zip(&neighbor_items.found) {
            let Some(entry_item) = entry_item else {
                continue;
            };
            let entry = Candidate::try_new(entry_point, D::distance(query, entry_item))?;
            candidates.push(Reverse(entry));
            w.push(entry);
            if w.len() > ef {
                w.pop();
            }
        }

        while let Some(Reverse(current)) = candidates.pop() {
            let current_distance = current.score();
            if (w.len() >= ef && current_distance > w.peek().unwrap().score())
                || beam_distances.cancelled()
            {
                break;
            }

            frontier.clear();
            frontier.extend(
                self.load_neighbors_for_mutation(txn, layer, current.node_id, mutation_cache)
                    .await?
                    .iter()
                    .copied()
                    .filter(|neighbor_id| visited.insert(*neighbor_id)),
            );
            unscored.clear();
            unscored.extend(
                frontier
                    .iter()
                    .copied()
                    .filter(|neighbor_id| beam_distances.memoized(layer, *neighbor_id).is_none()),
            );
            self.get_items_for_layer_cached_batch(
                txn,
                layer,
                unscored,
                mutation_cache,
                neighbor_items,
            )
            .await?;
            // The batch holds the unscored neighbors in frontier order.
            let mut unscored_items = neighbor_items.found.iter();
            newly_admitted_neighbors.clear();
            for &neighbor_id in frontier.iter() {
                let score = match beam_distances.memoized(layer, neighbor_id) {
                    Some(score) => score,
                    None => {
                        let Some(neighbor_item) = unscored_items
                            .next()
                            .expect("one batched lookup per unscored neighbor")
                        else {
                            continue;
                        };
                        let score = D::distance(query, neighbor_item);
                        beam_distances.record(layer, neighbor_id, score);
                        score
                    }
                };
                let candidate = Candidate::try_new(neighbor_id, score)?;
                let distance = candidate.score();
                if w.len() < ef || distance < w.peek().unwrap().score() {
                    candidates.push(Reverse(candidate));
                    w.push(candidate);
                    newly_admitted_neighbors.push((neighbor_id, distance));
                    if w.len() > ef {
                        w.pop();
                    }
                }
            }

            if remaining_layer0_neighbor_prefetch_budget > 0 {
                select_layer0_neighbor_prefetch_targets(
                    newly_admitted_neighbors,
                    mutation_cache,
                    remaining_layer0_neighbor_prefetch_budget,
                    prefetch_ranked,
                    prefetch_targets,
                );
                if !prefetch_targets.is_empty() {
                    let fetched = self
                        .prefetch_layer0_neighbors_for_mutation(
                            txn,
                            prefetch_targets,
                            mutation_cache,
                        )
                        .await?;
                    remaining_layer0_neighbor_prefetch_budget =
                        remaining_layer0_neighbor_prefetch_budget.saturating_sub(fetched);
                }
            }
        }

        // Every node enters the beam at most once, so candidates are unique
        // and an unstable sort orders them exactly as a stable one would.
        let mut results = w.drain().collect::<Vec<_>>();
        results.sort_unstable();
        Ok(results)
    }

    /// Greedily descends through reusable item and neighbor cache state.
    ///
    /// Like [`Self::search_layer_beam`], it never moves to
    /// `inserting_node_id`, whose item is already staged.
    pub(super) async fn search_layer_greedy_for_mutation(
        &self,
        cx: &mut MutationContext<'_, '_, D>,
        query: InsertQuery<'_, D>,
        entry_point: NodeId,
        layer: u16,
    ) -> Result<NodeId, HelixDbError> {
        let txn = cx.txn;
        let mutation_cache = &mut *cx.cache;
        let scratch = &mut *cx.scratch;
        let InsertQuery {
            node_id: inserting_node_id,
            item: query,
        } = query;
        let MutationScratch {
            visited,
            frontier,
            items,
            ..
        } = scratch;
        visited.clear();
        visited.insert(inserting_node_id);
        let mut current = entry_point;
        let Some(current_item) = self
            .get_item_for_layer_cached(txn, layer, current, mutation_cache)
            .await?
        else {
            tracing::warn!(
                index_name = %self.name(),
                index_id = self.id(),
                operation = "greedy_insert",
                traversal_layer = layer,
                stale_entry_point = entry_point,
                "missing HNSW greedy entry point item; reusing caller-provided entry point"
            );
            return Ok(entry_point);
        };
        let mut current_distance =
            Candidate::try_new(current, D::distance(query, current_item.as_ref()))?.score();
        visited.insert(current);

        loop {
            frontier.clear();
            frontier.extend(
                self.load_neighbors_for_mutation(txn, layer, current, mutation_cache)
                    .await?
                    .iter()
                    .copied()
                    .filter(|neighbor_id| visited.insert(*neighbor_id)),
            );
            self.get_items_for_layer_cached_batch(txn, layer, frontier, mutation_cache, items)
                .await?;
            let mut changed = false;
            for (&neighbor_id, item) in frontier.iter().zip(&items.found) {
                let Some(item) = item else {
                    continue;
                };
                let distance = Candidate::try_new(neighbor_id, D::distance(query, item))?.score();
                if distance < current_distance {
                    current = neighbor_id;
                    current_distance = distance;
                    changed = true;
                }
            }
            if !changed {
                return Ok(current);
            }
        }
    }

    /// Selects a bounded diverse neighbor set for one mutation layer.
    ///
    /// Candidate vectors are hydrated through the operation-local item cache
    /// before applying HNSW Algorithm 4. The method owns graph-selection policy
    /// only; row encoding and write staging remain behind the index storage
    /// primitives used by the surrounding mutation session.
    pub(in crate::search::vector) async fn select_neighbors_heuristic(
        &self,
        cx: &mut MutationContext<'_, '_, D>,
        query: &Item<'_, D>,
        candidates: &[Candidate],
        maximum_neighbors: usize,
        layer: u16,
    ) -> Result<Vec<NodeId>, HelixDbError> {
        let txn = cx.txn;
        let mutation_cache = &mut *cx.cache;
        let scratch = &mut *cx.scratch;
        let MutationScratch {
            node_ids: candidate_ids,
            items,
            ..
        } = scratch;
        candidate_ids.clear();
        candidate_ids.extend(
            candidates
                .iter()
                .take(maximum_neighbors * 2)
                .map(|candidate| candidate.node_id),
        );
        self.get_items_for_layer_cached_batch(txn, layer, candidate_ids, mutation_cache, items)
            .await?;
        // Zipping stops at the last hydrated candidate.
        select_diverse(
            query,
            candidates
                .iter()
                .copied()
                .zip(items.found.iter().map(Option::as_deref)),
            maximum_neighbors,
        )
    }

    /// Adds one reciprocal HNSW link and prunes the destination to its degree.
    ///
    /// A row with room takes the link. A full one keeps the diverse selection
    /// of its neighbors and the inserting node, and every neighbor it drops
    /// loses its link to `to_node` in the same operation cache, so links stay
    /// reciprocal before the flush boundary. Only a destination without an
    /// item, which no search returns, is cut by position instead.
    ///
    /// On layer 0 a full row keeps two kinds of neighbor the selection drops,
    /// and drops the inserting node instead:
    ///
    /// - One that `to_node` alone links. A node without a layer-0 link is out
    ///   of reach of every search, and of every later insert that could link
    ///   it again.
    /// - A copy of `to_node` that links none of the neighbors kept. Copies
    ///   beyond half a row are backfill, which later nodes push out one by
    ///   one; without this a large group of copies falls apart.
    ///
    /// The inserting node chose other neighbors too, and when every one of
    /// them drops it, [`Self::link_refused_node`] finds it a place.
    ///
    /// Two things are not promised:
    ///
    /// - A path to every node. A neighbor with another link can lose this one
    ///   though its other links lead only to nodes that `to_node` alone
    ///   connects to the rest of the graph.
    /// - A link to every node once links are one-way. The relink after a
    ///   delete leaves such links, and this reads the dropped node's own row,
    ///   which may list nodes that do not link it back.
    ///
    /// A node without an item is not worth a slot and is dropped as selected.
    /// A node without links on an upper layer is still found on layer 0, so
    /// those rows are pruned by the selection alone.
    pub(in crate::search::vector) async fn add_bidirectional_link(
        &self,
        cx: &mut MutationContext<'_, '_, D>,
        layer: u16,
        from: InsertQuery<'_, D>,
        to_node: NodeId,
        maximum_neighbors: usize,
    ) -> Result<(), HelixDbError> {
        let txn = cx.txn;
        let mutation_cache = &mut *cx.cache;
        let scratch = &mut *cx.scratch;
        let InsertQuery {
            node_id: from_node,
            item: from_item,
        } = from;
        let MutationScratch {
            neighbors: to_neighbors,
            frontier: hydrate,
            items,
            link_ranked: distances,
            rejected,
            ..
        } = scratch;
        to_neighbors.clear();
        to_neighbors.extend_from_slice(
            self.load_neighbors_for_mutation(txn, layer, to_node, mutation_cache)
                .await?,
        );
        if !to_neighbors.contains(&from_node) {
            to_neighbors.push(from_node);
        }
        if to_neighbors.len() <= maximum_neighbors {
            return self.stage_neighbors_for_mutation(layer, to_node, to_neighbors, mutation_cache);
        }

        // One batched read hydrates the destination and every candidate,
        // including the inserting node whose cached item feeds selection.
        hydrate.clear();
        hydrate.push(to_node);
        hydrate.extend_from_slice(to_neighbors);
        self.get_items_for_layer_cached_batch(txn, layer, hydrate, mutation_cache, items)
            .await?;
        distances.clear();
        // The batch holds the destination, then its neighbors in row order,
        // so each candidate keeps its position to find its item once ranked.
        let (mut kept, copy_distance) = match items.found.split_first() {
            Some((Some(to_item), neighbor_items)) => {
                for (position, (&neighbor_id, neighbor_item)) in
                    to_neighbors.iter().zip(neighbor_items).enumerate()
                {
                    if neighbor_id == from_node {
                        distances.push((
                            Candidate::try_new(neighbor_id, D::distance(to_item, from_item))?,
                            position,
                        ));
                        continue;
                    }
                    let Some(neighbor_item) = neighbor_item else {
                        continue;
                    };
                    distances.push((
                        Candidate::try_new(neighbor_id, D::distance(to_item, neighbor_item))?,
                        position,
                    ));
                }
                // Neighbors are unique, so an unstable sort orders them
                // exactly as a stable one would, and never by position.
                distances.sort_unstable();
                let kept = select_diverse(
                    to_item,
                    distances.iter().map(|&(candidate, position)| {
                        (candidate, neighbor_items[position].as_deref())
                    }),
                    maximum_neighbors,
                )?;
                (kept, D::distance(to_item, to_item))
            }
            // Nothing is ranked, so nothing below is measured against it.
            Some((None, _)) | None => (to_neighbors[..maximum_neighbors].to_vec(), 0.0),
        };

        // At most one dropped node has an item: the selection fills the row
        // while candidates last, and there is one more than it holds.
        rejected.clear();
        rejected.extend(
            to_neighbors
                .iter()
                .copied()
                .filter(|neighbor| !kept.contains(neighbor)),
        );
        for dropped in rejected.iter_mut() {
            let links = self
                .load_neighbors_for_mutation(txn, layer, *dropped, mutation_cache)
                .await?;
            let Some((ranked, _)) = distances
                .iter()
                .find(|(candidate, _)| layer == 0 && candidate.node_id == *dropped)
            else {
                continue;
            };
            let parts_copies = ranked.score() <= copy_distance
                && !links.iter().any(|linked| kept.contains(linked));
            if (links == [to_node] || parts_copies)
                && let Some(refused) = kept.iter_mut().find(|kept| **kept == from_node)
            {
                core::mem::swap(refused, dropped);
            }
        }

        self.stage_neighbors_for_mutation(layer, to_node, &kept, mutation_cache)?;
        // Every row left in `rejected` was loaded above.
        for &dropped in rejected.iter() {
            mutation_cache.unlink_loaded_neighbor(
                MutationOpCache::<D>::node_row_id(layer, dropped),
                to_node,
            )?;
        }
        Ok(())
    }

    /// Gives `node_id` a layer-0 link when every neighbor it chose refused it,
    /// and changes nothing otherwise.
    ///
    /// The two nearest of `candidates` with room in their rows take the node,
    /// so that losing one link later does not cut it off; the rows of the
    /// nearest ones were read by the search that found them. When every row is
    /// full, as in a group of nodes that all link each other, the node goes
    /// between the nearest candidate and a neighbor of it: each of the two
    /// links the node in place of the other, so whatever reached one through
    /// the other still does.
    async fn link_refused_node(
        &self,
        cx: &mut MutationContext<'_, '_, D>,
        node_id: NodeId,
        candidates: &[Candidate],
        maximum_neighbors: usize,
    ) -> Result<(), HelixDbError> {
        let txn = cx.txn;
        let mutation_cache = &mut *cx.cache;
        let neighbors = &mut cx.scratch.neighbors;
        // The insert staged this row, so it is loaded.
        let refused = mutation_cache
            .current_neighbors(MutationOpCache::<D>::node_row_id(0, node_id))
            .is_empty();
        let Some(nearest) = candidates.first().filter(|_| refused) else {
            return Ok(());
        };
        let mut takers = Vec::with_capacity(2);
        // Imperative: each step awaits a row, and the second one with room, or
        // with a link a deleted node of this ID left there, ends the search.
        for candidate in candidates {
            if takers.len() == 2 {
                break;
            }
            neighbors.clear();
            neighbors.extend_from_slice(
                self.load_neighbors_for_mutation(txn, 0, candidate.node_id, mutation_cache)
                    .await?,
            );
            if !neighbors.contains(&node_id) {
                if neighbors.len() >= maximum_neighbors {
                    continue;
                }
                neighbors.push(node_id);
                self.stage_neighbors_for_mutation(0, candidate.node_id, neighbors, mutation_cache)?;
            }
            takers.push(candidate.node_id);
        }
        if !takers.is_empty() {
            return self.stage_neighbors_for_mutation(0, node_id, &takers, mutation_cache);
        }
        let nearest = nearest.node_id;
        // Any neighbor of it will do, and all have an item: this candidate was
        // the first to be asked, and a full row drops a node without an item
        // before it refuses another.
        let beyond = *self
            .load_neighbors_for_mutation(txn, 0, nearest, mutation_cache)
            .await?
            .last()
            .expect("a full row links a node");
        for (owner, other) in [(nearest, beyond), (beyond, nearest)] {
            let row = self
                .load_neighbors_for_mutation(txn, 0, owner, mutation_cache)
                .await?;
            // A relink after a delete may have left the link one-way.
            if !row.contains(&other) {
                continue;
            }
            neighbors.clear();
            neighbors.extend(
                row.iter()
                    .filter(|linked| **linked != node_id)
                    .map(|linked| if *linked == other { node_id } else { *linked }),
            );
            self.stage_neighbors_for_mutation(0, owner, neighbors, mutation_cache)?;
        }
        self.stage_neighbors_for_mutation(0, node_id, &[nearest, beyond], mutation_cache)
    }
}

#[cfg(test)]
#[path = "last_link_tests.rs"]
mod last_link_tests;
#[cfg(test)]
#[path = "insert_tests.rs"]
mod tests;
