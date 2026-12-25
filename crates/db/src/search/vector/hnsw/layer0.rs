//! The layer-0 beam search: where a vector query does nearly all its reading.
//!
//! The search keeps the `ef` nearest vectors it has read (the beam) and
//! expands the nearest candidates first. Storage answers a batch of keys far
//! faster than the same keys one by one, so each step expands up to
//! [`EXPANDED_PER_STEP`] candidates and makes at most three batch reads:
//! their neighbor lists, the neighbors' SimHashes, and the neighbors'
//! vectors. A [`FittedCut`] may leave neighbors unread; without one the
//! search reads every neighbor it is named.
//!
//! The search reads one stable view and draws no randomness: the same graph,
//! query and beam give the same results whether SimHashes come from storage
//! or from the resident cache.
//!
//! It holds no lock and stages nothing, so dropping its future at any read,
//! as a passed deadline or a cancelled request does, stops it cleanly.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};

use bytes::Bytes;
use slatedb::DbReadOps;

use crate::encoding::NodeId;
use crate::error::HelixDbError;
use crate::search::vector::distance::Distance;
use crate::search::vector::item::{decode_item_borrowed, Item};
use crate::search::vector::simhash::SimHash;
use crate::search::vector::storage::{CanonicalVectorRowKey, VectorRows};
use crate::search::vector::SearchResult;

use super::cut::{FittedCut, Naming};
use super::index::VectorIndex;
use super::model::Candidate;

/// Candidates one step expands. Wider steps read vectors a nearer candidate
/// would have ruled out; narrower ones wait for more batches.
const EXPANDED_PER_STEP: usize = 8;

/// What one layer-0 search read and decided. Rows are counted as asked for,
/// present or not, and a SimHash served from memory is not a read.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[allow(
    dead_code,
    reason = "search hands its counters to the index seam; only tests read them"
)]
pub(crate) struct SearchStats {
    /// Steps that expanded at least one candidate.
    pub steps: usize,
    /// Candidates expanded, each reading one neighbor list.
    pub expansions: usize,
    /// Entries of every neighbor list read, repeats included.
    pub neighbors_examined: usize,
    /// Times a cut left a neighbor unread. A neighbor named again is judged
    /// again.
    pub skipped: usize,
    /// SimHash rows read.
    pub simhash_reads: usize,
    /// Vector rows read.
    pub vector_reads: usize,
    /// Batch reads made.
    pub batch_reads: usize,
    /// Vectors scored against the query.
    pub distance_computations: usize,
}

impl<D: Distance> VectorIndex<D> {
    /// Reads the stored vector of `node_id`, or `None` when it has none.
    pub(in crate::search::vector) async fn layer0_vector_bytes(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        node_id: NodeId,
        stats: &mut SearchStats,
    ) -> Result<Option<Bytes>, HelixDbError> {
        let (key, reads) = self
            .resolve_canonical_vector_key_counted(read, node_id, "resolving canonical vector key")
            .await?;
        stats.simhash_reads += reads.reads;
        stats.batch_reads += reads.multi_get_calls;
        let Some(key) = key else {
            return Ok(None);
        };
        stats.vector_reads += 1;
        VectorRows::new(read, self.row_keyspace())
            .canonical_vector_row(&key)
            .await
    }

    /// Scores the node layer 0 is entered through.
    ///
    /// When `entry_point` has no vector, the highest live entry candidate
    /// takes its place. `None` means no live entry is left, and the search
    /// has nothing to return.
    pub(super) async fn layer0_start(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        query: &Item<'_, D>,
        entry_point: NodeId,
        stats: &mut SearchStats,
    ) -> Result<Option<Candidate>, HelixDbError> {
        let mut entry = entry_point;
        let mut bytes = self.layer0_vector_bytes(read, entry, stats).await?;
        if bytes.is_none()
            && let Some(replacement) = self.find_live_entry_candidate_readonly(read).await?
        {
            tracing::warn!(
                index_name = %self.name(),
                index_id = self.id(),
                operation = "search_layer0",
                stale_entry_point = entry,
                replacement_entry_point = replacement,
                "recovered stale vector search entry point"
            );
            entry = replacement;
            bytes = self.layer0_vector_bytes(read, entry, stats).await?;
        }
        let Some(bytes) = bytes else {
            tracing::warn!(
                index_name = %self.name(),
                index_id = self.id(),
                operation = "search_layer0",
                stale_entry_point = entry,
                "unable to recover stale vector search entry point; returning empty results"
            );
            return Ok(None);
        };
        stats.distance_computations += 1;
        let item = decode_item_borrowed::<D>(&bytes, self.dimension())?;
        Candidate::try_new(entry, D::distance(query, &item)).map(Some)
    }

    /// Returns the `ef` nearest vectors reachable from `start`, nearest
    /// first and ties by node.
    ///
    /// The search ends when no candidate is left or the beam is full and the
    /// nearest candidate is worse than its worst entry. A neighbor whose
    /// vector row is missing is passed over.
    ///
    /// # Errors
    /// Fails when a named neighbor has no SimHash or a row is malformed.
    pub(super) async fn search_layer0(
        &self,
        read: &(impl DbReadOps + Send + Sync),
        query: &Item<'_, D>,
        start: Candidate,
        ef: usize,
        mut cut: Option<FittedCut<D>>,
        stats: &mut SearchStats,
    ) -> Result<Vec<SearchResult>, HelixDbError> {
        let rows = VectorRows::new(read, self.row_keyspace());
        // Nodes whose vector was asked for. A skipped neighbor is not one, so
        // a later list may still bring it in on a better prediction.
        let mut visited = HashSet::from([start.node_id]);
        let mut hashes: HashMap<NodeId, Option<SimHash>> = HashMap::new();
        let mut candidates = BinaryHeap::from([Reverse(start)]);
        let mut beam = BinaryHeap::from([start]);

        // Cleared and refilled by every step.
        let mut expanding: Vec<Candidate> = Vec::with_capacity(EXPANDED_PER_STEP);
        let mut nodes: Vec<NodeId> = Vec::new();
        let mut named: HashSet<NodeId> = HashSet::new();
        let mut frontier: Vec<(NodeId, Candidate)> = Vec::new();
        let mut reading: Vec<(CanonicalVectorRowKey, NodeId, Naming)> = Vec::new();
        let mut keys: Vec<CanonicalVectorRowKey> = Vec::new();
        loop {
            let worst = beam.peek().expect("the beam holds the start").score();
            let full = beam.len() >= ef;
            expanding.clear();
            while expanding.len() < EXPANDED_PER_STEP
                && let Some(Reverse(next)) = candidates.peek()
                && !(full && next.score() > worst)
            {
                expanding.push(*next);
                candidates.pop();
            }
            if expanding.is_empty() {
                break;
            }
            stats.steps += 1;
            stats.expansions += expanding.len();
            stats.batch_reads += 1;
            nodes.clear();
            nodes.extend(expanding.iter().map(|candidate| candidate.node_id));
            let lists = rows.layer0_neighbor_rows(&nodes).await?;

            // Expansions are nearest first, so a neighbor several of them
            // name is judged by the nearest.
            named.clear();
            frontier.clear();
            for (from, list) in expanding.iter().zip(lists) {
                let list = list.unwrap_or_default();
                stats.neighbors_examined += list.len();
                frontier.extend(
                    list.into_iter()
                        .filter(|node| !visited.contains(node) && named.insert(*node))
                        .map(|node| (node, *from)),
                );
            }
            if frontier.is_empty() {
                continue;
            }

            // Every vector key derives from its node's hash, so a search
            // without a cut needs these hashes too.
            nodes.extend(frontier.iter().map(|(node, _)| *node));
            let context = "reading layer-0 neighbors";
            let reads = self
                .fill_simhash_cache_for_nodes_counted(read, &nodes, &mut hashes, context)
                .await?;
            stats.simhash_reads += reads.reads;
            stats.batch_reads += reads.multi_get_calls;
            let hash_of = |node: NodeId| {
                hashes
                    .get(&node)
                    .copied()
                    .flatten()
                    .ok_or_else(|| self.missing_simhash_error(node, context))
            };

            let rule = if full {
                cut.as_ref().and_then(|cut| cut.rule(worst))
            } else {
                None
            };
            reading.clear();
            for &(node, from) in &frontier {
                let naming = Naming {
                    hash: hash_of(node)?,
                    from_hash: hash_of(from.node_id)?,
                    from_score: from.score(),
                };
                if rule.as_ref().is_some_and(|rule| rule.skips(&naming)) {
                    stats.skipped += 1;
                    continue;
                }
                visited.insert(node);
                let key = self.canonical_vector_key_from_simhash(node, naming.hash);
                reading.push((key, node, naming));
            }
            if reading.is_empty() {
                continue;
            }
            reading.sort_unstable_by(|left, right| left.0.physical_order(&right.0));
            keys.clear();
            keys.extend(reading.iter().map(|(key, ..)| key.clone()));
            stats.vector_reads += keys.len();
            stats.batch_reads += 1;
            let vectors = rows.canonical_vector_rows(&keys).await?;

            for ((_, node, naming), bytes) in reading.iter().zip(vectors) {
                let Some(bytes) = bytes else {
                    continue;
                };
                let item = decode_item_borrowed::<D>(&bytes, self.dimension())?;
                let candidate = Candidate::try_new(*node, D::distance(query, &item))?;
                stats.distance_computations += 1;
                if let Some(cut) = &mut cut {
                    cut.observe(naming, candidate.score());
                }
                if beam.len() < ef || beam.peek().is_some_and(|worst| candidate < *worst) {
                    candidates.push(Reverse(candidate));
                    beam.push(candidate);
                    if beam.len() > ef {
                        beam.pop();
                    }
                }
            }
        }

        Ok(beam
            .into_sorted_vec()
            .into_iter()
            .map(|candidate| SearchResult::new(candidate.node_id, candidate.distance()))
            .collect())
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/vector/layer0.rs"]
mod tests;
