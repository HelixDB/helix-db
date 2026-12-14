//! Transaction-local coalescing for current-format graph topology rows.
//!
//! Bitmap and adjacency rows are staged as associative membership deltas. The
//! transaction conflict metadata names each logical member, so mutations to
//! disjoint members of one physical row can commit concurrently without a
//! read/modify/write cycle.
//!
//! While the label identity copy runs, each label row's delta is also staged
//! under the row's retired hash key with the same members, so readers of the
//! hash rows stay exact and the copy only has to cover rows written before
//! it began (see [`crate::migrations`]'s label identity contract).

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use helix_planner::relational::allocation;
#[cfg(test)]
use slatedb::DbTransaction;

use crate::encoding::indexes::label;
use crate::encoding::indexes::{EdgeDirection, PropertyIndexKey};
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::{AdjacencyKey, DataKey, DataKeyKind, EdgePairIndexKey};
use crate::encoding::v2::values::adjacency as edges;
#[cfg(test)]
use crate::encoding::v2::values::indexes as secondary;
use crate::index_lifecycle::repository::LabelRowWrites;
use crate::search;
use crate::{HelixDbError, Result};

use crate::query_resources::{self, membership};
use crate::transaction::merges;
use membership::Change as MembershipMutation;

/// Logical identity for one shared bitmap row. Physical keys are encoded once
/// when the coalesced epoch is flushed. Label rows are keyed by the exact
/// label, so two labels never share a row.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum BitmapRow {
    NodeLabel {
        scope: DataScope,
        label: label::SharedLabel,
    },
    EdgePair {
        scope: DataScope,
        from: u64,
        to: u64,
    },
    EdgeLabelNeighbor {
        scope: DataScope,
        direction: EdgeDirection,
        node: u64,
        label: label::SharedLabel,
    },
    GlobalEdgeLabel {
        scope: DataScope,
        label: label::SharedLabel,
    },
}

impl BitmapRow {
    fn key(&self) -> DataKey<'_> {
        match self {
            Self::NodeLabel { scope, label } => DataKey::Data {
                scope: *scope,
                kind: DataKeyKind::PropertyIndex(PropertyIndexKey::NodeLabel(
                    label::NodeLabelKey::new(label.identity()),
                )),
            },
            Self::EdgePair { scope, from, to } => DataKey::Data {
                scope: *scope,
                kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(*from, *to)),
            },
            Self::EdgeLabelNeighbor {
                scope,
                direction,
                node,
                label,
            } => DataKey::Data {
                scope: *scope,
                kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabelNeighbor(
                    label::EdgeLabelNeighborKey::new(*direction, *node, label.identity()),
                )),
            },
            Self::GlobalEdgeLabel { scope, label } => DataKey::Data {
                scope: *scope,
                kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabel(
                    label::EdgeLabelKey::new(label.identity()),
                )),
            },
        }
    }

    /// The retired hash key of a label row, which a store whose label
    /// identity copy is running still reads; `None` for an edge pair row,
    /// which never had one.
    fn hash_key(&self) -> Option<Bytes> {
        let (scope, row) = match self {
            Self::NodeLabel { scope, label } => {
                (*scope, search::HashLabelRow::Node(label.identity().label()))
            }
            Self::EdgePair { .. } => return None,
            Self::EdgeLabelNeighbor {
                scope,
                direction,
                node,
                label,
            } => (
                *scope,
                search::HashLabelRow::Neighbor(*direction, *node, label.identity().label()),
            ),
            Self::GlobalEdgeLabel { scope, label } => {
                (*scope, search::HashLabelRow::Edge(label.identity().label()))
            }
        };
        Some(search::hash_label_key(scope, row))
    }
}

#[derive(Debug, Default)]
struct AdjacencyDelta {
    outgoing: membership::Delta,
    incoming: membership::Delta,
}

impl AdjacencyDelta {
    fn apply(
        &mut self,
        neighbor: u64,
        direction: helix_planner::ir::ExpandDirection,
        mutation: MembershipMutation,
    ) -> Result<()> {
        match direction {
            helix_planner::ir::ExpandDirection::Out => {
                self.outgoing.prepare(neighbor, mutation)?.apply()
            }
            helix_planner::ir::ExpandDirection::In => {
                self.incoming.prepare(neighbor, mutation)?.apply()
            }
            helix_planner::ir::ExpandDirection::Both => {
                let outgoing = self.outgoing.prepare(neighbor, mutation)?;
                let incoming = self.incoming.prepare(neighbor, mutation)?;
                outgoing.apply();
                incoming.apply();
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct TopologyMutationBatch {
    bitmaps: BTreeMap<BitmapRow, membership::Delta>,
    adjacency: BTreeMap<(DataScope, u64), AdjacencyDelta>,
    /// Each label this epoch touches, allocated once and shared by its rows.
    labels: BTreeSet<label::SharedLabel>,
    /// Heap bytes of the interned labels.
    label_bytes: usize,
    // Field order keeps collection admission alive until its maps are dropped.
    memory: Option<query_resources::Reservation>,
}
impl std::fmt::Debug for TopologyMutationBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TopologyMutationBatch")
            .field("bitmaps", &self.bitmaps)
            .field("adjacency", &self.adjacency)
            .field("labels", &self.labels)
            .finish_non_exhaustive()
    }
}
impl TopologyMutationBatch {
    fn admit_rows(&mut self, bitmaps: usize, adjacency: usize) -> Result<()> {
        self.admit(bitmaps, adjacency, self.labels.len(), self.label_bytes)
    }

    /// Admits the collection maps at the proposed sizes before any grows.
    fn admit(
        &mut self,
        bitmaps: usize,
        adjacency: usize,
        labels: usize,
        label_bytes: usize,
    ) -> Result<()> {
        let Some(memory) = &mut self.memory else {
            return Ok(());
        };
        let bitmap_bytes = if bitmaps == 0 {
            0
        } else {
            allocation::btree_bytes::<BitmapRow, membership::Delta>(bitmaps)
        };
        let adjacency_bytes = if adjacency == 0 {
            0
        } else {
            allocation::btree_bytes::<(DataScope, u64), AdjacencyDelta>(adjacency)
        };
        let label_map_bytes = if labels == 0 {
            0
        } else {
            allocation::btree_bytes::<label::SharedLabel, ()>(labels)
        };
        memory.resize(
            bitmap_bytes
                .saturating_add(adjacency_bytes)
                .saturating_add(label_map_bytes)
                .saturating_add(label_bytes),
        )
    }

    /// The epoch's shared copy of `label`, admitting its one allocation
    /// before making it.
    fn label(&mut self, label: label::LabelIdentity<'_>) -> Result<label::SharedLabel> {
        let Some(shared) = self.labels.get(label.label()) else {
            let label_bytes = self
                .label_bytes
                .saturating_add(label::SharedLabel::allocation_bytes(label));
            self.admit(
                self.bitmaps.len(),
                self.adjacency.len(),
                self.labels.len() + 1,
                label_bytes,
            )?;
            let shared = label::SharedLabel::new(label);
            self.labels.insert(shared.clone());
            self.label_bytes = label_bytes;
            return Ok(shared);
        };
        Ok(shared.clone())
    }
}

/// Transaction-owned topology mutations with a terminal prepared state.
pub(in crate::execution::interpreter) struct TopologyMutationRuntime {
    state: TopologyMutationRuntimeState,
    staged_keys: BTreeSet<Bytes>,
    staged_memory: Option<query_resources::Reservation>,
    budget: Option<query_resources::Budget>,
    /// The keys label rows go under, as the transaction's snapshot files them.
    label_rows: LabelRowWrites,
    /// Flushes that staged at least one row.
    #[cfg(test)]
    pub(super) staging_flushes: usize,
    /// Rows those flushes staged.
    #[cfg(test)]
    pub(super) staged_rows: usize,
}
impl std::fmt::Debug for TopologyMutationRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TopologyMutationRuntime")
            .field("state", &self.state)
            .field("staged_keys", &self.staged_keys)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Default)]
enum TopologyMutationRuntimeState {
    #[default]
    Collecting,
    Pending(TopologyMutationBatch),
    Prepared,
}

/// A runtime of a store whose label rows are published, without admission.
#[cfg(test)]
impl Default for TopologyMutationRuntime {
    fn default() -> Self {
        Self::new(None, LabelRowWrites::Exact)
    }
}

impl TopologyMutationRuntime {
    /// Bind collection growth to this request's optional memory admission,
    /// filing label rows under the keys `label_rows` names.
    pub(super) fn new(
        budget: Option<&query_resources::Budget>,
        label_rows: LabelRowWrites,
    ) -> Self {
        Self {
            state: TopologyMutationRuntimeState::default(),
            staged_keys: BTreeSet::new(),
            staged_memory: None,
            budget: budget.cloned(),
            label_rows,
            #[cfg(test)]
            staging_flushes: 0,
            #[cfg(test)]
            staged_rows: 0,
        }
    }

    /// Reads topology rows while preserving transaction-local staged overlays.
    pub(in crate::execution::interpreter) async fn observe(
        &self,
        transaction: &impl crate::transaction::Mutation,
        keys: &[Bytes],
    ) -> Result<Vec<Option<Bytes>>> {
        let mut values = vec![None; keys.len()];
        let mut snapshot_positions = Vec::new();
        let mut snapshot_keys = Vec::new();
        for (position, key) in keys.iter().enumerate() {
            if self.staged_keys.contains(key) {
                values[position] = transaction.get(key).await?;
            } else {
                snapshot_positions.push(position);
                snapshot_keys.push(key.clone());
            }
        }
        if !snapshot_keys.is_empty() {
            for (position, value) in snapshot_positions
                .into_iter()
                .zip(transaction.multi_get(&snapshot_keys).await?)
            {
                values[position] = value;
            }
        }
        Ok(values)
    }

    /// Whether a flushed delta has staged a merge on `key`.
    pub(in crate::execution::interpreter) fn staged(&self, key: &Bytes) -> bool {
        self.staged_keys.contains(key)
    }

    /// Adds one node-label membership through the canonical typed key.
    ///
    /// The caller must put or delete the node's own row in the same commit:
    /// write transactions decide node label membership from that row's
    /// conflict dependency, not the label row's (see
    /// `stream::filter::LabelDependency`).
    pub(in crate::execution::interpreter) fn add_node_label(
        &mut self,
        scope: DataScope,
        label: &str,
        node_id: u64,
    ) -> Result<()> {
        let label = self
            .collecting_batch()?
            .label(label::LabelIdentity::new(label)?)?;
        self.record_bitmap(
            BitmapRow::NodeLabel { scope, label },
            node_id,
            MembershipMutation::Present,
        )
    }

    /// Removes one node-label membership through the canonical typed key.
    ///
    /// The caller must put or delete the node's own row in the same commit:
    /// write transactions decide node label membership from that row's
    /// conflict dependency, not the label row's (see
    /// `stream::filter::LabelDependency`).
    pub(in crate::execution::interpreter) fn remove_node_label(
        &mut self,
        scope: DataScope,
        label: &str,
        node_id: u64,
    ) -> Result<()> {
        // No exact row holds a label too long for any key, so none has it to remove.
        let Ok(label) = label::LabelIdentity::new(label) else {
            return Ok(());
        };
        let label = self.collecting_batch()?.label(label)?;
        self.record_bitmap(
            BitmapRow::NodeLabel { scope, label },
            node_id,
            MembershipMutation::Absent,
        )
    }

    /// Adds one exact multigraph pair membership.
    pub(in crate::execution::interpreter) fn add_edge_pair(
        &mut self,
        scope: DataScope,
        from: u64,
        to: u64,
        edge_id: u64,
    ) -> Result<()> {
        self.record_bitmap(
            BitmapRow::EdgePair { scope, from, to },
            edge_id,
            MembershipMutation::Present,
        )
    }

    /// Removes one exact multigraph pair membership.
    pub(in crate::execution::interpreter) fn remove_edge_pair(
        &mut self,
        scope: DataScope,
        from: u64,
        to: u64,
        edge_id: u64,
    ) -> Result<()> {
        self.record_bitmap(
            BitmapRow::EdgePair { scope, from, to },
            edge_id,
            MembershipMutation::Absent,
        )
    }

    /// Adds outgoing, incoming, and global edge-label memberships.
    pub(in crate::execution::interpreter) fn add_edge_label(
        &mut self,
        scope: DataScope,
        from: u64,
        to: u64,
        label: &str,
        edge_id: u64,
    ) -> Result<()> {
        let label = self
            .collecting_batch()?
            .label(label::LabelIdentity::new(label)?)?;
        self.record_bitmap(
            BitmapRow::EdgeLabelNeighbor {
                scope,
                direction: EdgeDirection::Out,
                node: from,
                label: label.clone(),
            },
            to,
            MembershipMutation::Present,
        )?;
        self.record_bitmap(
            BitmapRow::EdgeLabelNeighbor {
                scope,
                direction: EdgeDirection::In,
                node: to,
                label: label.clone(),
            },
            from,
            MembershipMutation::Present,
        )?;
        self.record_bitmap(
            BitmapRow::GlobalEdgeLabel { scope, label },
            edge_id,
            MembershipMutation::Present,
        )
    }

    /// Removes the global edge-label membership for one physical edge.
    pub(in crate::execution::interpreter) fn remove_global_edge_label(
        &mut self,
        scope: DataScope,
        label: &str,
        edge_id: u64,
    ) -> Result<()> {
        // No exact row holds a label too long for any key, so none has it to remove.
        let Ok(label) = label::LabelIdentity::new(label) else {
            return Ok(());
        };
        let label = self.collecting_batch()?.label(label)?;
        self.record_bitmap(
            BitmapRow::GlobalEdgeLabel { scope, label },
            edge_id,
            MembershipMutation::Absent,
        )
    }

    /// Removes pair-level outgoing and incoming edge-label memberships.
    pub(in crate::execution::interpreter) fn remove_edge_label_neighbors(
        &mut self,
        scope: DataScope,
        from: u64,
        to: u64,
        label: &str,
    ) -> Result<()> {
        // No exact row holds a label too long for any key, so none has it to remove.
        let Ok(label) = label::LabelIdentity::new(label) else {
            return Ok(());
        };
        let label = self.collecting_batch()?.label(label)?;
        self.record_bitmap(
            BitmapRow::EdgeLabelNeighbor {
                scope,
                direction: EdgeDirection::Out,
                node: from,
                label: label.clone(),
            },
            to,
            MembershipMutation::Absent,
        )?;
        self.record_bitmap(
            BitmapRow::EdgeLabelNeighbor {
                scope,
                direction: EdgeDirection::In,
                node: to,
                label,
            },
            from,
            MembershipMutation::Absent,
        )
    }

    /// Adds one directed adjacency membership.
    pub(in crate::execution::interpreter) fn add_adjacency(
        &mut self,
        scope: DataScope,
        node: u64,
        neighbor: u64,
        direction: helix_planner::ir::ExpandDirection,
    ) -> Result<()> {
        self.record_adjacency(
            scope,
            node,
            neighbor,
            direction,
            MembershipMutation::Present,
        )
    }

    /// Removes one directed adjacency membership.
    pub(in crate::execution::interpreter) fn remove_adjacency(
        &mut self,
        scope: DataScope,
        node: u64,
        neighbor: u64,
        direction: helix_planner::ir::ExpandDirection,
    ) -> Result<()> {
        self.record_adjacency(scope, node, neighbor, direction, MembershipMutation::Absent)
    }

    fn record_bitmap(
        &mut self,
        row: BitmapRow,
        id: u64,
        mutation: MembershipMutation,
    ) -> Result<()> {
        let budget = self.budget.clone();
        let batch = self.collecting_batch()?;
        let Some(delta) = batch.bitmaps.get_mut(&row) else {
            // Admit map growth and the first member before publishing the row.
            // A rejected update must never leave an empty delta for later flush.
            batch.admit_rows(batch.bitmaps.len() + 1, batch.adjacency.len())?;
            let mut delta = membership::Delta::new(budget.as_ref())?;
            delta.prepare(id, mutation)?.apply();
            batch.bitmaps.insert(row, delta);
            return Ok(());
        };
        delta.prepare(id, mutation)?.apply();
        Ok(())
    }

    fn record_adjacency(
        &mut self,
        scope: DataScope,
        node: u64,
        neighbor: u64,
        direction: helix_planner::ir::ExpandDirection,
        mutation: MembershipMutation,
    ) -> Result<()> {
        let budget = self.budget.clone();
        let batch = self.collecting_batch()?;
        let row = (scope, node);
        let Some(delta) = batch.adjacency.get_mut(&row) else {
            batch.admit_rows(batch.bitmaps.len(), batch.adjacency.len() + 1)?;
            let mut delta = AdjacencyDelta {
                outgoing: membership::Delta::new(budget.as_ref())?,
                incoming: membership::Delta::new(budget.as_ref())?,
            };
            delta.apply(neighbor, direction, mutation)?;
            batch.adjacency.insert(row, delta);
            return Ok(());
        };
        delta.apply(neighbor, direction, mutation)
    }

    fn collecting_batch(&mut self) -> Result<&mut TopologyMutationBatch> {
        if matches!(self.state, TopologyMutationRuntimeState::Collecting) {
            self.state = TopologyMutationRuntimeState::Pending(TopologyMutationBatch {
                memory: self
                    .budget
                    .as_ref()
                    .map(|budget| budget.reserve(0))
                    .transpose()?,
                ..TopologyMutationBatch::default()
            });
        }
        match &mut self.state {
            TopologyMutationRuntimeState::Pending(batch) => Ok(batch),
            TopologyMutationRuntimeState::Collecting => {
                unreachable!("collecting state transitions to a pending batch")
            }
            TopologyMutationRuntimeState::Prepared => Err(HelixDbError::InvariantViolation(
                "prepared topology mutation runtime cannot collect another mutation".to_string(),
            )),
        }
    }

    /// Rows the collecting epoch would stage on its next flush.
    pub(in crate::execution::interpreter) fn pending_rows(&self) -> usize {
        match &self.state {
            TopologyMutationRuntimeState::Pending(batch) => {
                batch.bitmaps.len().saturating_add(batch.adjacency.len())
            }
            TopologyMutationRuntimeState::Collecting | TopologyMutationRuntimeState::Prepared => 0,
        }
    }

    /// Flushes one coalesced epoch and returns to the collecting state.
    pub(in crate::execution::interpreter) fn flush(
        &mut self,
        transaction: &impl crate::transaction::Mutation,
    ) -> Result<()> {
        let state = std::mem::take(&mut self.state);
        let batch = match state {
            TopologyMutationRuntimeState::Collecting => return Ok(()),
            TopologyMutationRuntimeState::Pending(batch) => batch,
            TopologyMutationRuntimeState::Prepared => {
                self.state = TopologyMutationRuntimeState::Prepared;
                return Err(HelixDbError::InvariantViolation(
                    "prepared topology mutation runtime cannot flush another epoch".to_string(),
                ));
            }
        };

        let TopologyMutationBatch {
            bitmaps,
            adjacency,
            // Rows share their labels' allocations, so the index can go.
            labels: _,
            label_bytes: _,
            mut memory,
        } = batch;
        // A label row goes under its hash key, its exact key, or both.
        let label_keys = match self.label_rows {
            LabelRowWrites::Hash | LabelRowWrites::Exact => 0,
            LabelRowWrites::HashAndExact => bitmaps
                .keys()
                .filter(|row| !matches!(row, BitmapRow::EdgePair { .. }))
                .count(),
        };
        let count = bitmaps
            .len()
            .checked_add(adjacency.len())
            .and_then(|rows| rows.checked_add(label_keys))
            .ok_or(HelixDbError::QueryMemoryLimitExceeded)?;
        if count == 0 {
            return Ok(());
        }
        // The temporary key vector and retained lookup tree own their container
        // admission. Each encoded key returned by the common batch owns its bytes.
        let key_vector_memory = self
            .budget
            .as_ref()
            .map(|budget| budget.reserve(count.saturating_mul(size_of::<Bytes>())))
            .transpose()?;
        if self.staged_memory.is_none() {
            self.staged_memory = self
                .budget
                .as_ref()
                .map(|budget| budget.reserve(0))
                .transpose()?;
        }
        self.staged_memory
            .as_mut()
            .map(|memory| {
                memory.resize(allocation::btree_bytes::<Bytes, ()>(
                    self.staged_keys.len().saturating_add(count),
                ))
            })
            .transpose()?;
        let mut merges = transaction.merge_batch(count)?;
        let mut staged_keys = Vec::with_capacity(count);
        for (row, delta) in bitmaps {
            let (delta, admission) = delta.into_parts();
            let hash_key = self.label_rows.hash().then(|| row.hash_key()).flatten();
            let exact_key = (hash_key.is_none() || self.label_rows.exact()).then(|| row.key());
            for key in hash_key
                .iter()
                .map(merges::Key::Encoded)
                .chain(exact_key.map(merges::Key::Typed))
            {
                staged_keys.push(merges.bitmap(key, &delta)?);
            }
            let Some(admission) = admission else {
                continue;
            };
            memory
                .as_mut()
                .expect("budgeted collection epoch")
                .absorb(admission);
        }

        for ((scope, node), delta) in adjacency {
            let (outgoing, out_admission) = delta.outgoing.into_parts();
            let (incoming, in_admission) = delta.incoming.into_parts();
            for admission in [out_admission, in_admission].into_iter().flatten() {
                memory
                    .as_mut()
                    .expect("budgeted collection epoch")
                    .absorb(admission);
            }
            let delta = edges::AdjacencyMembershipDelta::from_directions(outgoing, incoming);
            let key = DataKey::Data {
                scope,
                kind: DataKeyKind::Adjacency(AdjacencyKey::new(node)),
            };
            staged_keys.push(merges.adjacency(merges::Key::Typed(key), &delta)?);
        }

        merges.stage()?;
        #[cfg(test)]
        {
            self.staging_flushes += 1;
            self.staged_rows += count;
        }
        self.staged_keys.extend(staged_keys);
        drop(key_vector_memory);
        let Some(memory) = self.staged_memory.as_mut() else {
            return Ok(());
        };
        memory.shrink_to(allocation::btree_bytes::<Bytes, ()>(self.staged_keys.len()));
        Ok(())
    }

    /// Flushes the final epoch and seals the runtime for commit.
    pub(in crate::execution::interpreter) fn prepare(
        &mut self,
        transaction: &impl crate::transaction::Mutation,
    ) -> Result<()> {
        self.flush(transaction)?;
        self.state = TopologyMutationRuntimeState::Prepared;
        Ok(())
    }

    /// Consumes only a runtime that completed final preparation.
    pub(in crate::execution::interpreter) fn consume_prepared(self) -> Result<()> {
        match self.state {
            TopologyMutationRuntimeState::Prepared => Ok(()),
            TopologyMutationRuntimeState::Collecting | TopologyMutationRuntimeState::Pending(_) => {
                Err(HelixDbError::InvariantViolation(
                    "topology mutation runtime reached commit before prepare".to_string(),
                ))
            }
        }
    }
}

#[cfg(test)]
pub(super) fn node_label_key(scope: DataScope, label: &str) -> Bytes {
    DataKey::Data {
        scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::NodeLabel(label::NodeLabelKey::new(
            label::LabelIdentity::new(label).unwrap(),
        ))),
    }
    .to_bytes()
}

#[cfg(test)]
pub(super) fn edge_pair_key(scope: DataScope, from: u64, to: u64) -> Bytes {
    DataKey::Data {
        scope,
        kind: DataKeyKind::EdgePairIndex(EdgePairIndexKey::new(from, to)),
    }
    .to_bytes()
}

#[cfg(test)]
pub(super) fn edge_label_neighbor_key(
    scope: DataScope,
    direction: EdgeDirection,
    node: u64,
    label: &str,
) -> Bytes {
    DataKey::Data {
        scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabelNeighbor(
            label::EdgeLabelNeighborKey::new(
                direction,
                node,
                label::LabelIdentity::new(label).unwrap(),
            ),
        )),
    }
    .to_bytes()
}

#[cfg(test)]
pub(super) fn global_edge_label_key(scope: DataScope, label: &str) -> Bytes {
    DataKey::Data {
        scope,
        kind: DataKeyKind::PropertyIndex(PropertyIndexKey::EdgeLabel(label::EdgeLabelKey::new(
            label::LabelIdentity::new(label).unwrap(),
        ))),
    }
    .to_bytes()
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod admission_tests;
