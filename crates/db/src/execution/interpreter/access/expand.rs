//! Graph expansion execution for executable access plans.
//!
//! This module owns traversal expansion from current node rows to neighboring
//! node rows or concrete edge rows. Access dispatch and index/search lookup stay
//! in sibling modules.
//!
//! Contract: [`ExecutionContext::expansion_batch`] expands a batch of parents
//! exactly as expanding each alone would, in parent order and each parent's
//! neighbour order, while reading the batch's stored rows together: one
//! adjacency, label or endpoint row per distinct parent, then one edge pair
//! row per distinct pair. Rows of nearby keys are read by one forward scan,
//! rows of scattered keys, those past a scan that steps over too many rows,
//! and every row inside a write transaction, by concurrent point gets (see
//! [`Spread`]). Once one scan of an expansion costs more than point gets
//! would, its later batches read by point gets only (see [`Scans`]).

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use futures::{StreamExt as _, TryStreamExt as _};
use helix_planner::ir;

use super::super::storage;
use super::super::*;
use crate::encoding::keys;
use crate::encoding::keys::indexes::EdgeDirection;
use crate::encoding::v2::values;
use crate::query_resources::adjacency;
use crate::query_resources::bitmap;

/// Most parents one expansion batch reads together. Node and edge rows lie in
/// ID order, so the larger a batch of unordered parents, the closer its IDs.
pub(in crate::execution::interpreter) const EXPANSION_BATCH_ROWS: usize = 1024;

/// Largest average distance between the sorted IDs of one read at which one
/// forward scan reads their rows. Node and edge IDs are allocated in order,
/// so the rows between nearby IDs are few: the scan steps over them, about a
/// row or two per ID, within the entries a sorted read steps over before it
/// seeks. Farther apart, it would seek per key, which costs more than the
/// point get that replaces it.
pub(super) const DENSE_ID_GAP: u64 = 8;

/// How the keys of one read lie in the keyspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Spread {
    /// Close together: one forward scan reads them (see
    /// [`ExecutionContext::read_sorted`]).
    Dense,
    /// Far apart: concurrent point gets read them, up to the request's shared
    /// index-read allowance.
    Sparse,
}

impl Spread {
    /// The spread of `count` keys whose IDs lie `span` apart in all: the sum
    /// of the distances between consecutive keys.
    fn of(span: u64, count: usize) -> Self {
        let gaps = u64::try_from(count.saturating_sub(1)).unwrap_or(u64::MAX);
        if gaps > 0 && span <= gaps.saturating_mul(DENSE_ID_GAP) {
            Self::Dense
        } else {
            Self::Sparse
        }
    }
}

/// Whether the batches of one expansion still read nearby rows of each
/// keyspace by scan.
///
/// A scan whose steps over the rows between its keys cost more than its
/// allowance ([`storage::SortedRead::Over`]) turns scans of its keyspace off
/// for every later batch of the expansion: its keys lie among rows that cost
/// more to step over than point gets of theirs, as light parents' rows among
/// hubs' do, and the next batches' keys are most likely their neighbors. So
/// such an expansion steps over large rows in one batch, not in each. The
/// other keyspaces, whose rows lie apart, keep their scans.
#[derive(Debug, Default)]
pub(in crate::execution::interpreter) struct Scans {
    adjacency: Scan,
    outgoing_labels: Scan,
    incoming_labels: Scan,
    endpoints: Scan,
    pairs: Scan,
}

/// Whether one keyspace's scans of an expansion went over their allowance.
#[derive(Debug, Default)]
struct Scan {
    over: std::sync::atomic::AtomicBool,
}

/// How a keyspace stores its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stored {
    /// As merge operands: adjacency, label and pair rows. A multi-get
    /// restarts every merge it meets as a point get, so scattered keys take
    /// concurrent point gets, which resolve each merge chain in one pass.
    Merged,
    /// As whole values: edge endpoints. Scattered keys take one multi-get.
    Whole,
}

/// How much one bounded batch holds (see [`ExecutionContext::expansion_batch`]).
#[derive(Debug, Clone, Copy)]
pub(in crate::execution::interpreter) struct Bound {
    /// Most IDs the batch's parents expand to, unless its first parent alone
    /// has more.
    pub(in crate::execution::interpreter) ids: usize,
    /// Bytes of neighbor rows past which the batch reads no more of them.
    pub(in crate::execution::interpreter) row_bytes: usize,
}

/// Stored rows of a batch's distinct items, in ascending item order: of every
/// item asked for, or of the leading ones a read of bounded bytes reached.
struct Rows<T> {
    items: Vec<T>,
    values: Vec<Option<Bytes>>,
}

impl<T: Ord> Rows<T> {
    /// Whether `item`'s row was read: absent or not.
    fn holds(&self, item: &T) -> bool {
        self.items.binary_search(item).is_ok()
    }

    /// `item`'s row, `None` when it has none. `item`'s row must have been read.
    fn get(&self, item: &T) -> Option<&Bytes> {
        let position = self
            .items
            .binary_search(item)
            .expect("a batch looks up only rows it read");
        self.values[position].as_ref()
    }
}

/// One node's edges from its pair rows.
enum EdgeIds {
    /// The IDs of every pair row read so far, charged to the row budget, and
    /// how many: the pair rows of a node hold distinct edges.
    Read { ids: bitmap::Builder, count: usize },
    /// A pair row that does not decode: the node's expansion fails.
    Corrupt(Bytes),
}

impl EdgeIds {
    /// The IDs the node expands to so far.
    fn count(&self) -> usize {
        match self {
            Self::Read { count, .. } => *count,
            Self::Corrupt(_) => 0,
        }
    }
}

/// The leading parents of a bounded edge-output batch that fit its bound,
/// admitted in order as their nodes' pair rows are read.
struct Admission<'r> {
    rows: &'r [ExecutionRow],
    max_ids: Option<usize>,
    /// Parents admitted.
    admitted: usize,
    /// IDs the admitted parents expand to.
    held: usize,
}

impl Admission<'_> {
    /// Whether the next parent fits with `ids` IDs: the first always does.
    fn fits(&self, ids: usize) -> bool {
        self.admitted == 0
            || self
                .max_ids
                .is_none_or(|max_ids| self.held.saturating_add(ids) <= max_ids)
    }

    /// Admits the next parents whose edges are all read: those whose nodes'
    /// `places` in the read order lie before `place`, and parents without
    /// pair rows. Answers false at the first that does not fit.
    fn advance(
        &mut self,
        place: usize,
        places: &BTreeMap<u64, usize>,
        edges: &BTreeMap<u64, EdgeIds>,
    ) -> bool {
        while let Some(row) = self.rows.get(self.admitted) {
            let ids = match row.current {
                Some(ElementRef::Node(id)) => {
                    if places.get(&id).is_some_and(|at| *at >= place) {
                        return true;
                    }
                    edges.get(&id).map_or(0, EdgeIds::count)
                }
                Some(ElementRef::Edge(_)) | None => 0,
            };
            if !self.fits(ids) {
                return false;
            }
            self.held = self.held.saturating_add(ids);
            self.admitted += 1;
        }
        true
    }
}

/// A batch's neighbor rows, as one expansion reads them.
enum NeighborRows {
    /// Adjacency rows, of edges with any label, of which the expansion takes
    /// `direction`.
    Any {
        rows: Rows<u64>,
        direction: ir::ExpandDirection,
    },
    /// Label rows of each read direction.
    Labeled {
        outgoing: Option<Rows<u64>>,
        incoming: Option<Rows<u64>>,
    },
}

impl NeighborRows {
    /// Whether `node`'s rows were read.
    fn holds(&self, node: u64) -> bool {
        match self {
            Self::Any { rows, .. } => rows.holds(&node),
            Self::Labeled { outgoing, incoming } => [outgoing, incoming]
                .into_iter()
                .flatten()
                .all(|rows| rows.holds(&node)),
        }
    }
}

/// One node's decoded neighbor rows, admitted while held.
enum Neighbors {
    /// No stored row.
    Absent,
    /// Its adjacency row, of which the expansion takes `direction`.
    Adjacency {
        edges: adjacency::Adjacency,
        direction: ir::ExpandDirection,
    },
    /// Its label rows of each read direction.
    Labeled {
        outgoing: Option<bitmap::Bitmap>,
        incoming: Option<bitmap::Bitmap>,
    },
}

impl Neighbors {
    /// Targets of the node's outgoing edges, when the expansion reads them.
    fn outgoing(&self) -> Option<&roaring::RoaringTreemap> {
        match self {
            Self::Absent => None,
            Self::Adjacency { edges, direction } => {
                (*direction != ir::ExpandDirection::In).then_some(&edges.nxts_out)
            }
            Self::Labeled { outgoing, .. } => outgoing.as_deref(),
        }
    }

    /// Sources of the node's incoming edges, when the expansion reads them.
    fn incoming(&self) -> Option<&roaring::RoaringTreemap> {
        match self {
            Self::Absent => None,
            Self::Adjacency { edges, direction } => {
                (*direction != ir::ExpandDirection::Out).then_some(&edges.nxts_in)
            }
            Self::Labeled { incoming, .. } => incoming.as_deref(),
        }
    }
}

impl<'db> ExecutionContext<'db> {
    /// Expands every input row, in parent order and each parent's neighbour
    /// order.
    ///
    /// Parents are taken a batch at a time and dropped once expanded, so the
    /// input is freed as the output grows. Each batch reads its rows
    /// together (see [`Self::expansion_batch`]). The first failing parent in
    /// order fails the expansion.
    pub(in crate::execution::interpreter) async fn expand(
        &self,
        input: ExecutionValue,
        plan: &ir::ExpandPlan,
    ) -> Result<ExecutionValue> {
        let mut rows = self.stream_rows(input, "expand")?.into_iter();
        let label = match plan.output {
            ir::ExpandOutput::Nodes => None,
            ir::ExpandOutput::Edges => self.edge_output_label(&plan.label).await?,
        };
        let mut expanded = Vec::new();
        let scans = Scans::default();
        loop {
            let window = rows.by_ref().take(EXPANSION_BATCH_ROWS).collect::<Vec<_>>();
            if window.is_empty() {
                return Ok(ExecutionValue::Stream(expanded));
            }
            let parents = self
                .expansion_batch(&window, plan, label.as_ref(), None, &scans)
                .await?;
            for (row, ids) in window.iter().zip(parents) {
                for id in ids? {
                    self.check_execution_deadline()?;
                    let mut next = row.clone();
                    next.set_current(match plan.output {
                        ir::ExpandOutput::Nodes => ElementRef::Node(id),
                        ir::ExpandOutput::Edges => ElementRef::Edge(id),
                    });
                    expanded.push(next);
                }
            }
        }
    }

    /// Neighborhood candidates for a graph-pattern expansion. Label-neighbor
    /// indexes prune endpoints, but parallel edges can have different types.
    /// The row operator must check candidate types before expanding another hop.
    /// This avoids reading the global relationship-label bitmap per source node.
    #[cfg(test)]
    pub(in crate::execution::interpreter) async fn expand_edge_candidate_ids(
        &self,
        node_id: u64,
        direction: ir::ExpandDirection,
        label: &ir::ExpandLabelPlan,
        target: Option<u64>,
        batch_size: usize,
    ) -> Result<bitmap::Bitmap> {
        Box::pin(super::EdgeCursor::new(
            self, node_id, direction, label, target, batch_size,
        ))
        .await?
        .collect(self, None)
        .await
    }

    /// Expands each of `rows` as expanding it alone would: the IDs it expands
    /// to in order, or the error decoding one of its stored rows raises.
    ///
    /// A node parent expands to its neighbors (node output) or the IDs of its
    /// edges (edge output) in the plan's direction and label, ascending and
    /// without repeats. An edge parent expands to its endpoint in the plan's
    /// direction, both endpoints keeping the path's order; edge output takes
    /// node parents only. Other rows, absent elements and an absent edge
    /// label expand to nothing.
    ///
    /// Each distinct stored row the batch needs is read once, and all of one
    /// kind together. A storage error fails the whole batch.
    ///
    /// With a `bound`, only the batch's leading parents expand, and always
    /// the first: the result then holds one item per leading parent, and the
    /// caller expands the rest again. The leading parents are those whose
    /// expansions total at most `bound.ids` IDs, edge IDs for edge output,
    /// and whose neighbor rows the batch read: it reads them in key order and
    /// stops after the row that takes their bytes past `bound.row_bytes`, per
    /// direction of label rows. Without a bound, every parent expands.
    ///
    /// `scans` is the expansion's, shared by all its batches.
    pub(in crate::execution::interpreter) async fn expansion_batch(
        &self,
        rows: &[ExecutionRow],
        plan: &ir::ExpandPlan,
        label: Option<&EdgeOutputExpansionLabel<'_>>,
        bound: Option<Bound>,
        scans: &Scans,
    ) -> Result<Vec<Result<Vec<u64>>>> {
        self.check_execution_deadline()?;
        #[cfg(test)]
        self.pull_work
            .expansion_parents
            .fetch_add(rows.len(), std::sync::atomic::Ordering::Relaxed);
        let max_ids = bound.map(|bound| bound.ids);
        let row_bytes = bound.map(|bound| bound.row_bytes);
        match plan.output {
            ir::ExpandOutput::Nodes => {
                let (rows, neighbors) = self
                    .read_leading_neighbor_rows(rows, plan.direction, &plan.label, row_bytes, scans)
                    .await?;
                let edges = rows
                    .iter()
                    .filter_map(|row| match row.current {
                        Some(ElementRef::Edge(id)) => Some(id),
                        Some(ElementRef::Node(_)) | None => None,
                    })
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>();
                let endpoints = self
                    .read_rows_by_id(edges, Stored::Whole, &scans.endpoints, None, |id| {
                        Some(self.storage_key(keys::DataKeyKind::EdgeEndpoints(
                            keys::EdgeEndpointsKey::new(id),
                        )))
                    })
                    .await?;
                let expanded = rows.iter().map(|row| match row.current {
                    Some(ElementRef::Node(id)) => {
                        let neighbors = self.decode_neighbors(&neighbors, id)?;
                        Ok(match (neighbors.outgoing(), neighbors.incoming()) {
                            (Some(outgoing), Some(incoming)) => {
                                (outgoing | incoming).into_iter().collect()
                            }
                            (Some(ids), None) | (None, Some(ids)) => ids.iter().collect(),
                            (None, None) => Vec::new(),
                        })
                    }
                    Some(ElementRef::Edge(id)) => {
                        let Some(value) = endpoints.get(&id) else {
                            return Ok(Vec::new());
                        };
                        let value = values::edge_endpoints::EdgeEndpointsValue::decode(value)?;
                        Ok(edge_endpoint_ids(
                            row,
                            value.source(),
                            value.target(),
                            plan.direction,
                        ))
                    }
                    None => Ok(Vec::new()),
                });
                // The parent past the bound is expanded, then dropped.
                Ok(leading(expanded, max_ids, |ids| ids.as_ref().map_or(0, Vec::len)).collect())
            }
            ir::ExpandOutput::Edges => {
                let Some(label) = label else {
                    return Ok(rows.iter().map(|_| Ok(Vec::new())).collect());
                };
                let (label_plan, filter) = match label {
                    EdgeOutputExpansionLabel::Any => (&ir::ExpandLabelPlan::Any, None),
                    EdgeOutputExpansionLabel::Label { label, edge_ids } => (
                        &ir::ExpandLabelPlan::Label((*label).clone()),
                        Some(edge_ids),
                    ),
                };
                let (rows, neighbors) = self
                    .read_leading_neighbor_rows(rows, plan.direction, label_plan, row_bytes, scans)
                    .await?;
                let both = plan.direction == ir::ExpandDirection::Both;
                // Each neighbor pair holds at least one edge, so the parents
                // whose pairs fit the bound hold every parent whose edges do.
                // Nodes are decoded in parent order while the parents fit, so
                // a batch decodes the neighbors of those parents and of one
                // more, not of every parent it read.
                let mut probed = BTreeMap::<u64, Result<Neighbors>>::new();
                let parents = leading(rows.iter(), max_ids, |row| match row.current {
                    Some(ElementRef::Node(id)) => probed
                        .entry(id)
                        .or_insert_with(|| self.decode_neighbors(&neighbors, id))
                        .as_ref()
                        .map_or(0, |neighbors| node_pairs(id, neighbors, both).count()),
                    Some(ElementRef::Edge(_)) | None => 0,
                })
                .count();
                let rows = &rows[..parents];
                // Those parents' nodes, each decoded once, in parent order:
                // those whose rows decode, and those whose rows do not.
                let mut order = Vec::new();
                let mut decoded = BTreeMap::new();
                let mut corrupt = BTreeSet::new();
                for row in rows {
                    let Some(ElementRef::Node(id)) = row.current else {
                        continue;
                    };
                    if decoded.contains_key(&id) || corrupt.contains(&id) {
                        continue;
                    }
                    let neighbors = probed
                        .remove(&id)
                        .unwrap_or_else(|| self.decode_neighbors(&neighbors, id));
                    match neighbors {
                        Ok(neighbors) => {
                            order.push(id);
                            decoded.insert(id, neighbors);
                        }
                        // Running out of memory fails the batch, as a read
                        // error does: only a row that does not decode fails
                        // its parents.
                        Err(HelixDbError::QueryMemoryLimitExceeded) => {
                            return Err(HelixDbError::QueryMemoryLimitExceeded);
                        }
                        Err(_) => {
                            corrupt.insert(id);
                        }
                    }
                }
                // The node past the bound, if any.
                drop(probed);
                // Each node's place in the order its pairs are read.
                let places = order
                    .iter()
                    .enumerate()
                    .map(|(place, node)| (*node, place))
                    .collect::<BTreeMap<_, _>>();
                let mut wanted = order.iter().enumerate().flat_map(|(place, node)| {
                    node_pairs(*node, &decoded[node], both).map(move |pair| (place, *node, pair))
                });
                // Pair rows are read a chunk at a time, in parent order, so a
                // node of many edges holds its edge IDs, not every pair row
                // and key at once. Parallel edges make a pair hold many IDs:
                // the parents are admitted by their edge IDs as their pairs
                // are read, and reading stops at the first that does not fit.
                let budget = self.row_memory.as_ref();
                let mut edge_ids = BTreeMap::<u64, EdgeIds>::new();
                let mut admission = Admission {
                    rows,
                    max_ids,
                    admitted: 0,
                    held: 0,
                };
                'pairs: loop {
                    let chunk = wanted
                        .by_ref()
                        .take(EXPANSION_BATCH_ROWS)
                        .collect::<Vec<_>>();
                    if chunk.is_empty() {
                        admission.advance(order.len(), &places, &edge_ids);
                        break;
                    }
                    let pairs = chunk
                        .iter()
                        .map(|(_, _, pair)| *pair)
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .collect();
                    let pair_rows = self.read_pair_rows(pairs, &scans.pairs).await?;
                    for (place, node, pair) in chunk {
                        // The nodes before this one hold all their edges.
                        if !admission.advance(place, &places, &edge_ids) {
                            break 'pairs;
                        }
                        let entry = match edge_ids.entry(node) {
                            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                            std::collections::btree_map::Entry::Vacant(entry) => {
                                entry.insert(EdgeIds::Read {
                                    ids: bitmap::Builder::new(budget)?,
                                    count: 0,
                                })
                            }
                        };
                        let (EdgeIds::Read { ids, count }, Some(value)) =
                            (&mut *entry, pair_rows.get(&pair))
                        else {
                            continue;
                        };
                        let edges = match bitmap::Bitmap::decode_builtin(value, budget) {
                            Ok(edges) => edges,
                            Err(HelixDbError::QueryMemoryLimitExceeded) => {
                                return Err(HelixDbError::QueryMemoryLimitExceeded);
                            }
                            Err(_) => {
                                *entry = EdgeIds::Corrupt(value.clone());
                                continue;
                            }
                        };
                        for edge in edges
                            .iter()
                            .filter(|edge| filter.is_none_or(|filter| filter.contains(*edge)))
                        {
                            ids.insert(edge)?;
                            *count += 1;
                        }
                        // This node's parent is the next to admit.
                        if !admission.fits(*count) {
                            break 'pairs;
                        }
                    }
                }
                Ok(rows[..admission.admitted]
                    .iter()
                    .map(|row| {
                        let Some(ElementRef::Node(id)) = row.current else {
                            return Ok(Vec::new());
                        };
                        // Decoding a row that failed again raises its error.
                        match (corrupt.contains(&id), edge_ids.get(&id)) {
                            (true, _) => Err(self
                                .decode_neighbors(&neighbors, id)
                                .err()
                                .expect("a row that does not decode never does")),
                            (false, None) => Ok(Vec::new()),
                            (false, Some(EdgeIds::Read { ids, .. })) => {
                                Ok(ids.treemap().iter().collect())
                            }
                            (false, Some(EdgeIds::Corrupt(value))) => {
                                Err(bitmap::Bitmap::decode_builtin(value, None)
                                    .expect_err("a pair row decodes the same every time"))
                            }
                        }
                    })
                    .collect())
            }
        }
    }

    /// The leading `rows`, at least one, whose neighbor rows a read of at
    /// most `row_bytes` reaches, and those rows: every row without a limit.
    async fn read_leading_neighbor_rows<'r>(
        &self,
        rows: &'r [ExecutionRow],
        direction: ir::ExpandDirection,
        label: &ir::ExpandLabelPlan,
        row_bytes: Option<usize>,
        scans: &Scans,
    ) -> Result<(&'r [ExecutionRow], NeighborRows)> {
        let mut rows = rows;
        loop {
            let nodes = rows
                .iter()
                .filter_map(|row| match row.current {
                    Some(ElementRef::Node(id)) => Some(id),
                    Some(ElementRef::Edge(_)) | None => None,
                })
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            let neighbors = self
                .read_neighbor_rows(nodes, direction, label, row_bytes, scans)
                .await?;
            let read = rows
                .iter()
                .take_while(|row| match row.current {
                    Some(ElementRef::Node(id)) => neighbors.holds(id),
                    Some(ElementRef::Edge(_)) | None => true,
                })
                .count();
            if read > 0 || rows.is_empty() {
                return Ok((&rows[..read], neighbors));
            }
            // The rows read lie before the first parent's: read it alone, as
            // a read reaches at least its first row.
            assert!(rows.len() > 1, "a read reaches its first row");
            rows = &rows[..1];
        }
    }

    pub(in crate::execution::interpreter) async fn edge_output_label<'a>(
        &self,
        label: &'a ir::ExpandLabelPlan,
    ) -> Result<Option<EdgeOutputExpansionLabel<'a>>> {
        match label {
            ir::ExpandLabelPlan::Any => Ok(Some(EdgeOutputExpansionLabel::Any)),
            ir::ExpandLabelPlan::Label(label) => {
                let edge_ids = self.lookup_global_edge_label_index(label.as_ref()).await?;
                Ok((!edge_ids.is_empty())
                    .then_some(EdgeOutputExpansionLabel::Label { label, edge_ids }))
            }
        }
    }

    /// The neighbor rows of `nodes` (ascending, distinct) that expanding in
    /// `direction` across `label` edges reads: of the leading nodes a read of
    /// each direction's rows, of at most `row_bytes`, reaches.
    async fn read_neighbor_rows(
        &self,
        nodes: Vec<u64>,
        direction: ir::ExpandDirection,
        label: &ir::ExpandLabelPlan,
        row_bytes: Option<usize>,
        scans: &Scans,
    ) -> Result<NeighborRows> {
        let ir::ExpandLabelPlan::Label(label) = label else {
            return Ok(NeighborRows::Any {
                rows: self
                    .read_rows_by_id(nodes, Stored::Merged, &scans.adjacency, row_bytes, |id| {
                        Some(
                            self.storage_key(keys::DataKeyKind::Adjacency(
                                keys::AdjacencyKey::new(id),
                            )),
                        )
                    })
                    .await?,
                direction,
            });
        };
        let layout = self.label_row_layout()?;
        let read = async |index_direction, nodes| {
            let scan = match index_direction {
                EdgeDirection::Out => &scans.outgoing_labels,
                EdgeDirection::In => &scans.incoming_labels,
            };
            self.read_rows_by_id(nodes, Stored::Merged, scan, row_bytes, |id| {
                crate::search::neighbor_label_row_key(
                    layout,
                    index_direction,
                    id,
                    label.as_ref(),
                    self.tenant_scope,
                )
            })
            .await
        };
        let outgoing = match direction {
            ir::ExpandDirection::Out | ir::ExpandDirection::Both => {
                Some(read(EdgeDirection::Out, nodes.clone()).await?)
            }
            ir::ExpandDirection::In => None,
        };
        // Incoming rows only of the nodes whose outgoing rows were read.
        let nodes = match &outgoing {
            Some(rows) => rows.items.clone(),
            None => nodes,
        };
        let incoming = match direction {
            ir::ExpandDirection::In | ir::ExpandDirection::Both => {
                Some(read(EdgeDirection::In, nodes).await?)
            }
            ir::ExpandDirection::Out => None,
        };
        Ok(NeighborRows::Labeled { outgoing, incoming })
    }

    /// Decodes `node`'s neighbors from a batch's rows: an absent row has none.
    fn decode_neighbors(&self, rows: &NeighborRows, node: u64) -> Result<Neighbors> {
        #[cfg(test)]
        self.pull_work
            .neighbor_decodes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let budget = self.row_memory.as_ref();
        let labeled = |rows: &Option<Rows<u64>>| {
            rows.as_ref()
                .map(|rows| match rows.get(&node) {
                    Some(value) => bitmap::Bitmap::decode_builtin(value, budget),
                    None => bitmap::Bitmap::empty(budget),
                })
                .transpose()
        };
        Ok(match rows {
            NeighborRows::Any { rows, direction } => match rows.get(&node) {
                Some(value) => Neighbors::Adjacency {
                    edges: adjacency::Adjacency::decode(value, budget)?,
                    direction: *direction,
                },
                None => Neighbors::Absent,
            },
            NeighborRows::Labeled { outgoing, incoming } => Neighbors::Labeled {
                outgoing: labeled(outgoing)?,
                incoming: labeled(incoming)?,
            },
        })
    }

    /// The rows of `ids` (ascending, distinct), stored as `stored`, `key`
    /// naming each ID's row: `None` when it can have none. With `max_bytes`,
    /// of the leading IDs a read of at most that many bytes reaches (see
    /// [`Self::read_keys`]).
    async fn read_rows_by_id(
        &self,
        mut ids: Vec<u64>,
        stored: Stored,
        scan: &Scan,
        max_bytes: Option<usize>,
        key: impl Fn(u64) -> Option<Bytes>,
    ) -> Result<Rows<u64>> {
        let spread = match (ids.first(), ids.last()) {
            (Some(first), Some(last)) => Spread::of(last - first, ids.len()),
            _ => Spread::Sparse,
        };
        let keyed = ids
            .iter()
            .enumerate()
            .filter_map(|(position, id)| Some((key(*id)?, position)))
            .collect::<Vec<_>>();
        // Every row key read by ID, adjacency, endpoint and label rows of
        // either layout, leads with its big-endian ID after a prefix shared
        // by the read, so the keys ascend as the IDs do.
        let keys = keyed.iter().map(|(key, _)| key.clone()).collect::<Vec<_>>();
        let read = self
            .read_keys(&keys, spread, stored, scan, max_bytes)
            .await?;
        // The IDs before the first whose key was not read.
        let reached = keyed
            .get(read.len())
            .map_or(ids.len(), |(_, position)| *position);
        ids.truncate(reached);
        let mut values = vec![None; reached];
        for ((_, position), value) in keyed.into_iter().zip(read) {
            values[position] = value;
        }
        Ok(Rows { items: ids, values })
    }

    /// The edge pair rows of `pairs` (ascending, distinct): at most
    /// [`EXPANSION_BATCH_ROWS`] of them.
    async fn read_pair_rows(
        &self,
        pairs: Vec<(u64, u64)>,
        scan: &Scan,
    ) -> Result<Rows<(u64, u64)>> {
        #[cfg(test)]
        self.pull_work
            .pair_reads
            .fetch_add(pairs.len(), std::sync::atomic::Ordering::Relaxed);
        // Pair keys lead with their from IDs. The rows between pairs of one
        // node are its pairs to the IDs between, of the expansion's label or
        // not: their number is unknown here, so a scan that steps over many
        // hands the rest to point gets (see [`ExecutionContext::read_sorted`]).
        let spread = match (pairs.first(), pairs.last()) {
            (Some((first, _)), Some((last, _))) => Spread::of(last - first, pairs.len()),
            _ => Spread::Sparse,
        };
        // Pair keys order as their pairs do.
        let keys = pairs
            .iter()
            .map(|(from, to)| {
                self.storage_key(keys::DataKeyKind::EdgePairIndex(
                    keys::EdgePairIndexKey::new(*from, *to),
                ))
            })
            .collect::<Vec<_>>();
        let values = self
            .read_keys(&keys, spread, Stored::Merged, scan, None)
            .await?;
        Ok(Rows {
            items: pairs,
            values,
        })
    }

    /// The values of `keys` (strictly ascending), read as their `spread` and
    /// `stored` form suit, and as the expansion's `scan` of their keyspace
    /// allows.
    ///
    /// With `max_bytes`, merge-backed rows are read in key order only until
    /// one takes the bytes read past it: the values of the leading keys, at
    /// least one, up to that one. Point gets read concurrently, so up to
    /// their concurrency of rows past it are read, then dropped.
    async fn read_keys(
        &self,
        keys: &[Bytes],
        spread: Spread,
        stored: Stored,
        scan: &Scan,
        max_bytes: Option<usize>,
    ) -> Result<Vec<Option<Bytes>>> {
        use std::sync::atomic::Ordering::Relaxed;
        // A scan in a write transaction records its whole range as read, so
        // another request's commit to any key in it, read or not, would fail
        // this request's commit. Point gets record only the keys they read.
        let spread = match (self.active_write_tx(), scan.over.load(Relaxed)) {
            (None, false) => spread,
            (Some(_), _) | (_, true) => Spread::Sparse,
        };
        // A scan that steps over too many rows between its keys stops, and
        // the keys it did not read are read as scattered ones.
        let mut values = match spread {
            Spread::Dense => match self.read_sorted(keys, max_bytes).await? {
                storage::SortedRead::Within(values) => values,
                storage::SortedRead::Over(values) => {
                    scan.over.store(true, Relaxed);
                    values
                }
                storage::SortedRead::Full(values) => return Ok(values),
            },
            Spread::Sparse => Vec::with_capacity(keys.len()),
        };
        let keys = &keys[values.len()..];
        match (keys, stored) {
            ([], _) => return Ok(values),
            (_, Stored::Whole) => {
                assert!(max_bytes.is_none(), "whole rows are read unbounded");
                values.extend(self.multi_get_raw(keys).await?);
                return Ok(values);
            }
            (_, Stored::Merged) => {}
        }
        let mut bytes = values.iter().flatten().map(Bytes::len).sum::<usize>();
        // The extra concurrent reads come from the request's shared allowance.
        let extra = self
            .shared_index_reads
            .take(keys.len().clamp(1, super::PARALLEL_INDEX_READS.get()) - 1);
        // A chunk's reads are created up front: a mapped stream's closure
        // would not be general over the key borrow the request future holds.
        for chunk in keys.chunks(EXPANSION_BATCH_ROWS) {
            let mut reads = Vec::with_capacity(chunk.len());
            for key in chunk {
                reads.push(self.get_raw(key));
            }
            let reads = reads.into_iter();
            // Tests count a read in flight from when the stream takes it.
            #[cfg(test)]
            let reads = CountedReads {
                db: &self.db.inner,
                reads,
            };
            let mut reads = futures::stream::iter(reads).buffered(1 + extra.taken);
            while let Some(value) = reads.try_next().await? {
                bytes += value.as_ref().map_or(0, Bytes::len);
                values.push(value);
                if max_bytes.is_some_and(|max_bytes| bytes > max_bytes) {
                    return Ok(values);
                }
            }
        }
        drop(extra);
        Ok(values)
    }
}

/// The endpoints an edge parent expands to in `direction`: for both
/// directions, the endpoint the row's path did not arrive from.
fn edge_endpoint_ids(
    row: &ExecutionRow,
    from: u64,
    to: u64,
    direction: ir::ExpandDirection,
) -> Vec<u64> {
    match direction {
        ir::ExpandDirection::Out => vec![to],
        ir::ExpandDirection::In => vec![from],
        ir::ExpandDirection::Both => {
            let previous_node =
                row.path
                    .elements()
                    .iter()
                    .rev()
                    .find_map(|element| match element {
                        ElementRef::Node(id) => Some(*id),
                        ElementRef::Edge(_) => None,
                    });
            match previous_node {
                Some(previous) if previous == from => vec![to],
                Some(previous) if previous == to => vec![from],
                _ if from == to => vec![from],
                _ => vec![from, to],
            }
        }
    }
}

/// The leading `items` whose `ids` total at most `max_ids`, and always the
/// first; every item without a bound, whose `ids` are then not counted.
/// `ids` is called in item order, up to the first item past the bound.
fn leading<T>(
    items: impl Iterator<Item = T>,
    max_ids: Option<usize>,
    mut ids: impl FnMut(&T) -> usize,
) -> impl Iterator<Item = T> {
    // The IDs of the items taken so far, none before the first.
    let mut taken = None::<usize>;
    items.map_while(move |item| {
        let Some(max_ids) = max_ids else {
            return Some(item);
        };
        let total = taken.unwrap_or(0).saturating_add(ids(&item));
        let fits = taken.is_none() || total <= max_ids;
        taken = Some(total);
        fits.then_some(item)
    })
}

/// The `(from, to)` edge pairs of `node`'s neighbors. With both directions
/// a self-loop's pair occurs once.
fn node_pairs(
    node: u64,
    neighbors: &Neighbors,
    both: bool,
) -> impl Iterator<Item = (u64, u64)> + '_ {
    let outgoing = neighbors
        .outgoing()
        .into_iter()
        .flat_map(|ids| ids.iter())
        .map(move |to| (node, to));
    let incoming = neighbors
        .incoming()
        .into_iter()
        .flat_map(|ids| ids.iter())
        .filter(move |from| !(both && *from == node))
        .map(move |from| (from, node));
    outgoing.chain(incoming)
}

pub(in crate::execution::interpreter) enum EdgeOutputExpansionLabel<'a> {
    Any,
    Label {
        label: &'a ir::NonEmptyString,
        edge_ids: crate::query_resources::bitmap::Bitmap,
    },
}

/// Reads counted in the database's in-flight test counters from when the
/// stream takes each until it finishes or is dropped. A type, not a mapping
/// closure, which would not be general over the lifetimes the reads borrow.
#[cfg(test)]
struct CountedReads<'a, I> {
    db: &'a crate::HelixDBInner,
    reads: I,
}

#[cfg(test)]
impl<'a, I: Iterator> Iterator for CountedReads<'a, I> {
    type Item = CountedRead<'a, I::Item>;

    fn next(&mut self) -> Option<Self::Item> {
        let read = Box::pin(self.reads.next()?);
        Some(CountedRead {
            _in_flight: super::secondary_set::InFlightChild::start(self.db),
            read,
        })
    }
}

/// One read of [`CountedReads`], counted while it lives.
#[cfg(test)]
struct CountedRead<'a, F> {
    _in_flight: super::secondary_set::InFlightChild<'a>,
    read: std::pin::Pin<Box<F>>,
}

#[cfg(test)]
impl<F: std::future::Future> std::future::Future for CountedRead<'_, F> {
    type Output = F::Output;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<F::Output> {
        self.get_mut().read.as_mut().poll(cx)
    }
}

#[cfg(test)]
mod tests {
    use helix_planner::context;

    use super::super::super::test_support;
    use super::*;

    #[tokio::test]
    async fn pair_batches_are_bounded_deduplicate_members_and_release_failed_admission() {
        let db = test_support::open_db("expand-pair-batches").await;
        let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        ctx.row_memory = Some(crate::query_resources::Budget::new(2 * 1024 * 1024));
        for target in 0..1025 {
            let ids = [target % 11, 100 + target % 11].into_iter().collect();
            let mut bytes = values::indexes::equality::SecondaryEqualityBitmapValue::new(ids)
                .encode()
                .to_vec();
            // Built-in pair rows retain the portable-prefix compatibility rule.
            bytes.push(255);
            db.inner_db()
                .put(
                    ctx.storage_key(keys::DataKeyKind::EdgePairIndex(
                        keys::EdgePairIndexKey::new(7, target),
                    )),
                    bytes::Bytes::from(bytes),
                )
                .await
                .unwrap();
        }
        ctx.enable_request_read_view().await.unwrap();
        let filter = (0..11).collect::<roaring::RoaringTreemap>();
        for batch_size in [512, 17] {
            let cursor = super::super::EdgeCursor::from_pairs(
                (0..1026).map(|target| (7, target)).collect(),
                batch_size,
            );
            let output = Box::pin(cursor.collect(&ctx, Some(&filter))).await.unwrap();
            assert_eq!(
                output.iter().collect::<Vec<_>>(),
                (0..11).collect::<Vec<_>>()
            );
            drop(output);
            assert_eq!(
                ctx.row_memory.as_ref().unwrap().available(),
                2 * 1024 * 1024
            );
        }
        let budget = ctx.row_memory.as_ref().unwrap();
        // Merge-backed pair keys are read with point gets, never multi-gets.
        assert_eq!(budget.reads().point_gets, 2 * 1026);
        assert_eq!(budget.reads().multi_get_batches, 0);
        let empty = super::super::EdgeCursor::empty(512)
            .collect(&ctx, None)
            .await
            .unwrap();
        assert!(empty.is_empty());
        drop(empty);
        assert_eq!(budget.reads().point_gets, 2 * 1026);
        let cursor =
            super::super::EdgeCursor::from_pairs((0..1026).map(|target| (7, target)).collect(), 16);
        let (batch, rest) = Box::pin(cursor.next_batch(&ctx)).await.unwrap().unwrap();
        assert_eq!(batch.ids().len(), 16);
        assert_eq!(budget.reads().point_gets, 2 * 1026 + 16);
        assert!(budget.available() < 2 * 1024 * 1024);
        drop(batch);
        drop(rest);
        assert_eq!(budget.available(), 2 * 1024 * 1024);
        ctx.row_memory = Some(crate::query_resources::Budget::new(32 * 1024));
        let cursor =
            super::super::EdgeCursor::from_pairs((0..512).map(|target| (7, target)).collect(), 512);
        assert!(matches!(
            Box::pin(cursor.next_batch(&ctx)).await,
            Err(HelixDbError::QueryMemoryLimitExceeded)
        ));
        assert_eq!(ctx.row_memory.as_ref().unwrap().reads().point_gets, 0);
        assert_eq!(ctx.row_memory.as_ref().unwrap().available(), 32 * 1024);
        ctx.close_request_read_view().unwrap();
        db.close().await.unwrap();
    }

    /// Labeled edge expansion decodes the source's label-neighbor row for the
    /// selected direction. A corrupt row fails the expansion in that direction
    /// instead of reading as an empty neighborhood.
    #[tokio::test]
    async fn corrupt_label_neighbor_rows_fail_labeled_edge_expansion() {
        use crate::encoding::indexes;
        let db = test_support::open_db("expand-corrupt-label-neighbors").await;
        let alice = test_support::add_user(&db, "alice").await;
        let bob = test_support::add_user(&db, "bob").await;
        test_support::add_edge(&db, alice, bob, "KNOWS").await;
        let label = test_support::name("KNOWS");
        for (index_direction, node) in [
            (indexes::EdgeDirection::Out, alice),
            (indexes::EdgeDirection::In, bob),
        ] {
            db.inner_db()
                .put(
                    keys::DataKey::Data {
                        scope: keys::scope::DataScope::LegacyUnscoped,
                        kind: keys::DataKeyKind::PropertyIndex(
                            indexes::PropertyIndexKey::EdgeLabelNeighbor(
                                indexes::label::EdgeLabelNeighborKey::new(
                                    index_direction,
                                    node,
                                    indexes::label::LabelIdentity::new(label.as_ref()).unwrap(),
                                ),
                            ),
                        ),
                    }
                    .to_bytes(),
                    bytes::Bytes::from_static(b"corrupt label-neighbor bitmap"),
                )
                .await
                .unwrap();
        }
        let ctx = ExecutionContext::new(&db, context::ParamBindings::default());

        for (direction, node) in [
            (ir::ExpandDirection::Out, alice),
            (ir::ExpandDirection::In, bob),
        ] {
            assert!(matches!(
                ctx.expand(
                    ExecutionValue::Stream(vec![ExecutionRow::current(ElementRef::Node(node))]),
                    &ir::ExpandPlan {
                        direction,
                        label: ir::ExpandLabelPlan::Label(label.clone()),
                        output: ir::ExpandOutput::Edges,
                    },
                )
                .await,
                Err(HelixDbError::Encoding(_))
            ));
            assert!(matches!(
                ctx.expand_edge_candidate_ids(
                    node,
                    direction,
                    &ir::ExpandLabelPlan::Label(label.clone()),
                    None,
                    512,
                )
                .await,
                Err(HelixDbError::Encoding(_))
            ));
        }
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn bound_endpoint_expansion_probes_exact_pairs_in_every_direction() {
        let db = test_support::open_db("expand-bound-endpoints").await;
        let a = test_support::add_user(&db, "a").await;
        let b = test_support::add_user(&db, "b").await;
        let forward = test_support::add_edge(&db, a, b, "R").await;
        let parallel = test_support::add_edge(&db, a, b, "S").await;
        let backward = test_support::add_edge(&db, b, a, "R").await;
        let self_loop = test_support::add_edge(&db, a, a, "R").await;
        let mut ctx = ExecutionContext::new(&db, context::ParamBindings::default());
        ctx.row_memory = Some(crate::query_resources::Budget::new(1024 * 1024));
        // Unreadable adjacency proves this path does not scan the neighborhood.
        db.inner_db()
            .put(
                ctx.storage_key(keys::DataKeyKind::Adjacency(keys::AdjacencyKey::new(a))),
                bytes::Bytes::from_static(b"must not decode adjacency"),
            )
            .await
            .unwrap();
        ctx.enable_request_read_view().await.unwrap();
        for (direction, target, expected, reads) in [
            (ir::ExpandDirection::Out, b, vec![forward, parallel], 1),
            (ir::ExpandDirection::In, b, vec![backward], 1),
            (
                ir::ExpandDirection::Both,
                b,
                vec![forward, parallel, backward],
                2,
            ),
            (ir::ExpandDirection::Both, a, vec![self_loop], 1),
            (ir::ExpandDirection::Out, u64::MAX, vec![], 1),
        ] {
            let before = ctx.row_memory.as_ref().unwrap().reads();
            let ids = ctx
                .expand_edge_candidate_ids(
                    a,
                    direction,
                    &ir::ExpandLabelPlan::Any,
                    Some(target),
                    512,
                )
                .await
                .unwrap();
            assert_eq!(ids.into_iter().collect::<Vec<_>>(), expected);
            let after = ctx.row_memory.as_ref().unwrap().reads();
            assert_eq!(after.point_gets - before.point_gets, reads);
            assert_eq!(after.multi_get_batches, before.multi_get_batches);
            assert_eq!(ctx.row_memory.as_ref().unwrap().available(), 1024 * 1024);
        }
        ctx.close_request_read_view().unwrap();
        db.close().await.unwrap();
    }

    #[tokio::test]
    async fn any_node_expansion_covers_all_directions_and_missing_adjacency() {
        let db = test_support::open_db("expand-any-node-directions").await;
        let alice = test_support::add_user(&db, "alice").await;
        let bob = test_support::add_user(&db, "bob").await;
        let carol = test_support::add_user(&db, "carol").await;
        test_support::add_edge(&db, alice, bob, "KNOWS").await;
        test_support::add_edge(&db, carol, alice, "FOLLOWS").await;
        let context = ExecutionContext::new(&db, context::ParamBindings::default());
        let node_ids = |value: ExecutionValue| {
            let ExecutionValue::Stream(rows) = value else {
                panic!("expansion should return a stream");
            };
            rows.into_iter()
                .map(|row| match row.current {
                    Some(ElementRef::Node(id)) => id,
                    other => panic!("expected expanded node row, got {other:?}"),
                })
                .collect::<Vec<_>>()
        };

        for (direction, expected) in [
            (ir::ExpandDirection::Out, vec![bob]),
            (ir::ExpandDirection::In, vec![carol]),
            (ir::ExpandDirection::Both, vec![bob, carol]),
        ] {
            let value = context
                .expand(
                    ExecutionValue::Stream(vec![ExecutionRow::current(ElementRef::Node(alice))]),
                    &ir::ExpandPlan {
                        direction,
                        label: ir::ExpandLabelPlan::Any,
                        output: ir::ExpandOutput::Nodes,
                    },
                )
                .await
                .expect("any-node expansion succeeds");
            assert_eq!(node_ids(value), expected);
        }

        let missing = context
            .expand(
                ExecutionValue::Stream(vec![ExecutionRow::current(ElementRef::Node(u64::MAX))]),
                &ir::ExpandPlan {
                    direction: ir::ExpandDirection::Out,
                    label: ir::ExpandLabelPlan::Any,
                    output: ir::ExpandOutput::Nodes,
                },
            )
            .await
            .expect("missing adjacency is empty");
        assert_eq!(missing, ExecutionValue::Stream(Vec::new()));
    }

    #[tokio::test]
    async fn edge_current_node_expansion_uses_direction_path_and_self_loop_contracts() {
        let db = test_support::open_db("expand-edge-current-directions").await;
        let alice = test_support::add_user(&db, "alice").await;
        let bob = test_support::add_user(&db, "bob").await;
        let edge = test_support::add_edge(&db, alice, bob, "KNOWS").await;
        let self_edge = test_support::add_edge(&db, alice, alice, "SELF").await;
        let context = ExecutionContext::new(&db, context::ParamBindings::default());
        let node_ids = |value: ExecutionValue| {
            let ExecutionValue::Stream(rows) = value else {
                panic!("expansion should return a stream");
            };
            rows.into_iter()
                .map(|row| match row.current {
                    Some(ElementRef::Node(id)) => id,
                    other => panic!("expected expanded node row, got {other:?}"),
                })
                .collect::<Vec<_>>()
        };
        let mut from_path = ExecutionRow::current(ElementRef::Node(alice));
        from_path.set_current(ElementRef::Edge(edge));
        let mut to_path = ExecutionRow::current(ElementRef::Node(bob));
        to_path.set_current(ElementRef::Edge(edge));

        let both = context
            .expand(
                ExecutionValue::Stream(vec![
                    ExecutionRow::current(ElementRef::Edge(edge)),
                    from_path,
                    to_path,
                    ExecutionRow::current(ElementRef::Edge(self_edge)),
                    ExecutionRow::current(ElementRef::Edge(u64::MAX)),
                    ExecutionRow::empty(),
                ]),
                &ir::ExpandPlan {
                    direction: ir::ExpandDirection::Both,
                    label: ir::ExpandLabelPlan::Any,
                    output: ir::ExpandOutput::Nodes,
                },
            )
            .await
            .expect("edge-current both expansion succeeds");
        assert_eq!(node_ids(both), vec![alice, bob, bob, alice, alice]);

        for (direction, expected) in [
            (ir::ExpandDirection::Out, vec![bob]),
            (ir::ExpandDirection::In, vec![alice]),
        ] {
            let value = context
                .expand(
                    ExecutionValue::Stream(vec![ExecutionRow::current(ElementRef::Edge(edge))]),
                    &ir::ExpandPlan {
                        direction,
                        label: ir::ExpandLabelPlan::Any,
                        output: ir::ExpandOutput::Nodes,
                    },
                )
                .await
                .expect("edge-current directed expansion succeeds");
            assert_eq!(node_ids(value), expected);
        }
    }

    #[tokio::test]
    async fn edge_output_expansion_skips_absent_labels_non_nodes_and_missing_adjacency() {
        let db = test_support::open_db("expand-edge-output-empty-inputs").await;
        let alice = test_support::add_user(&db, "alice").await;
        let bob = test_support::add_user(&db, "bob").await;
        let edge = test_support::add_edge(&db, alice, bob, "KNOWS").await;
        let context = ExecutionContext::new(&db, context::ParamBindings::default());

        let absent_label = context
            .expand(
                ExecutionValue::Stream(vec![ExecutionRow::current(ElementRef::Node(alice))]),
                &ir::ExpandPlan {
                    direction: ir::ExpandDirection::Out,
                    label: ir::ExpandLabelPlan::Label(test_support::name("MISSING")),
                    output: ir::ExpandOutput::Edges,
                },
            )
            .await
            .expect("absent edge label is empty");
        assert_eq!(absent_label, ExecutionValue::Stream(Vec::new()));

        let non_nodes = context
            .expand(
                ExecutionValue::Stream(vec![
                    ExecutionRow::current(ElementRef::Edge(edge)),
                    ExecutionRow::empty(),
                    ExecutionRow::current(ElementRef::Node(u64::MAX)),
                ]),
                &ir::ExpandPlan {
                    direction: ir::ExpandDirection::Both,
                    label: ir::ExpandLabelPlan::Any,
                    output: ir::ExpandOutput::Edges,
                },
            )
            .await
            .expect("non-node and missing adjacency inputs are skipped");
        assert_eq!(non_nodes, ExecutionValue::Stream(Vec::new()));
    }
}
