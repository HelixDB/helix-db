//! Node storage mutation contracts.
//!
//! Each helper stages the authoritative node row together with every V2
//! secondary/vector/text action captured by the request transaction. Active
//! secondary/vector generations receive physical entry
//! changes; hidden building generations receive one coalesced entity delta in
//! that same transaction.

use std::collections::{BTreeMap, BTreeSet};

use super::contracts::label_of;
use super::edge::PairMembers;
use super::MutationIndexContext;
use super::*;
use crate::index_lifecycle::graph_mutation::{
    CanonicalPropertyRow, GraphEntity, GraphMutationTransition, PropertyEdit, PropertyEditOutcome,
};

/// Nodes read and staged together. Each batch ends with a topology flush,
/// because the next batch's reads must see it. A delete's peak memory follows its largest
/// batch, so a batch also ends at the node reaching [`DELETE_BATCH_PAIRS`], and
/// shrinks when the request's budget refuses it.
const NODE_DELETE_BATCH: usize = 512;

/// Neighbor pairs that end a batch. Each pair loads a pair row and its edges.
const DELETE_BATCH_PAIRS: usize = 4096;

/// Topology rows a delete collects before flushing them. A flush builds one
/// merge per row, so this bounds its working memory, and the deltas waiting
/// for it, at what deleting a few nodes needs. Staging uses the batch's
/// observations, so a flush in mid-batch changes no result.
pub(in crate::execution::interpreter) const DELETE_FLUSH_ROWS: usize = 512;

/// One batch's node rows and the neighbor pairs attached to them.
struct ObservedNodeDeletions {
    rows: BTreeMap<u64, CanonicalPropertyRow>,
    pairs: BTreeSet<(u64, u64)>,
    /// Requested nodes covered, in ID order. The rest wait for a later batch.
    covered: usize,
    _memory: Option<crate::query_resources::Reservation>,
}

/// Sorted, deduplicated node-row observations with an ordered mutation overlay.
pub(super) struct ObservedNodeRows {
    rows: BTreeMap<u64, Option<CanonicalPropertyRow>>,
    _memory: Option<crate::query_resources::Reservation>,
}

/// Distinct node-existence observations used by batched endpoint validation.
pub(super) struct ObservedNodeExistence {
    present: BTreeSet<u64>,
}

impl ObservedNodeExistence {
    pub(super) fn contains(&self, node_id: u64) -> bool {
        self.present.contains(&node_id)
    }

    pub(super) fn require(&self, node_id: u64) -> Result<()> {
        if self.present.contains(&node_id) {
            Ok(())
        } else {
            Err(HelixDbError::NodeNotFound(node_id))
        }
    }
}

impl ObservedNodeRows {
    pub(super) fn observed(&self, node_id: u64) -> Option<CanonicalPropertyRow> {
        self.rows.get(&node_id).cloned().flatten()
    }

    /// Moves the row out, releasing the observation's hold on it.
    pub(super) fn take(&mut self, node_id: u64) -> Option<CanonicalPropertyRow> {
        self.rows.remove(&node_id).flatten()
    }

    pub(super) fn replace(&mut self, node_id: u64, row: Option<CanonicalPropertyRow>) {
        assert!(
            self.rows.insert(node_id, row).is_some(),
            "a node observation overlay only replaces requested entities"
        );
    }
}

impl<'db> ExecutionContext<'db> {
    pub(super) async fn store_node(
        &self,
        txn: &impl crate::transaction::Mutation,
        node_id: u64,
        properties: Vec<Property>,
        index_context: &mut MutationIndexContext,
    ) -> Result<()> {
        let transition = GraphMutationTransition::create(
            self.tenant_scope,
            GraphEntity::node(node_id),
            CanonicalPropertyRow::new_with_budget(properties, self.row_memory.as_ref())?,
        );
        let properties = transition
            .after()
            .expect("a create transition has an after row")
            .properties();
        if let Some(label) = label_of(properties) {
            index_context
                .topology_mutations()
                .add_node_label(self.tenant_scope, label, node_id)?;
        }
        let encoded = transition
            .after()
            .expect("a create transition has an after row")
            .write_payload();
        index_context.maintain_graph_indexes(transition, self.row_memory.as_ref())?;
        index_context.stage_property_row(
            txn,
            self.tenant_scope,
            GraphEntity::node(node_id),
            Some(encoded),
            self.row_memory.as_ref(),
        )?;
        Ok(())
    }

    pub(super) async fn set_node_property_observed(
        &self,
        txn: &impl crate::transaction::Mutation,
        node_id: u64,
        property: Property,
        observed: Option<CanonicalPropertyRow>,
        index_context: &mut MutationIndexContext,
    ) -> Result<CanonicalPropertyRow> {
        if property.name == "$label" && property.value.as_str().is_none() {
            return Err(HelixDbError::Query(
                "node `$label` mutations require a string value".to_string(),
            ));
        }
        let Some(before) = observed else {
            return Err(HelixDbError::InvariantViolation(
                "Active text graph source disagrees with its supplied before state".to_string(),
            ));
        };
        let outcome = GraphMutationTransition::edit_with_budget(
            self.tenant_scope,
            GraphEntity::node(node_id),
            before,
            PropertyEdit::set(property),
            self.row_memory.as_ref(),
        )?;
        let PropertyEditOutcome::Changed(transition) = outcome else {
            let PropertyEditOutcome::Unchanged(row) = outcome else {
                unreachable!("property edit outcomes are closed")
            };
            return Ok(row);
        };
        let old_properties = transition
            .before()
            .expect("a replacement transition has a before row")
            .properties();
        let properties = transition
            .after()
            .expect("a replacement transition has an after row")
            .properties();
        let old_label = label_of(old_properties);
        if transition
            .changed()
            .expect("a replacement transition has changed properties")
            .contains("$label")
        {
            let Some(new_label) = label_of(properties) else {
                return Err(HelixDbError::InvariantViolation(
                    "validated node label lost its string value".to_string(),
                ));
            };
            if old_label != Some(new_label) {
                old_label
                    .map(|old_label| {
                        index_context.topology_mutations().remove_node_label(
                            self.tenant_scope,
                            old_label,
                            node_id,
                        )
                    })
                    .transpose()?;
                index_context.topology_mutations().add_node_label(
                    self.tenant_scope,
                    new_label,
                    node_id,
                )?;
            }
        }
        let encoded = transition
            .after()
            .expect("a replacement transition has an after row")
            .write_payload();
        let final_row = transition
            .after()
            .expect("a replacement transition has an after row")
            .clone();
        index_context.maintain_graph_indexes(transition, self.row_memory.as_ref())?;
        index_context.stage_property_row(
            txn,
            self.tenant_scope,
            GraphEntity::node(node_id),
            Some(encoded),
            self.row_memory.as_ref(),
        )?;
        Ok(final_row)
    }

    pub(super) async fn remove_node_property_observed(
        &self,
        txn: &impl crate::transaction::Mutation,
        node_id: u64,
        name: &ir::NonEmptyString,
        observed: Option<CanonicalPropertyRow>,
        index_context: &mut MutationIndexContext,
    ) -> Result<Option<CanonicalPropertyRow>> {
        if name.as_ref() == "$label" {
            return Err(HelixDbError::Query(
                "node `$label` cannot be removed".to_string(),
            ));
        }
        let Some(before) = observed else {
            return Ok(None);
        };
        let outcome = GraphMutationTransition::edit_with_budget(
            self.tenant_scope,
            GraphEntity::node(node_id),
            before,
            PropertyEdit::remove(name.as_ref()),
            self.row_memory.as_ref(),
        )?;
        let PropertyEditOutcome::Changed(transition) = outcome else {
            let PropertyEditOutcome::Unchanged(row) = outcome else {
                unreachable!("property edit outcomes are closed")
            };
            return Ok(Some(row));
        };
        let encoded = transition
            .after()
            .expect("a replacement transition has an after row")
            .write_payload();
        let final_row = transition
            .after()
            .expect("a replacement transition has an after row")
            .clone();
        index_context.maintain_graph_indexes(transition, self.row_memory.as_ref())?;
        index_context.stage_property_row(
            txn,
            self.tenant_scope,
            GraphEntity::node(node_id),
            Some(encoded),
            self.row_memory.as_ref(),
        )?;
        Ok(Some(final_row))
    }

    pub(super) async fn observe_node_rows(
        &self,
        txn: &impl crate::transaction::Mutation,
        node_ids: impl IntoIterator<Item = u64>,
    ) -> Result<ObservedNodeRows> {
        let requested = super::observations::RowKeys::new(
            node_ids,
            super::observations::Kind::Nodes,
            self.tenant_scope,
            self.row_memory.as_ref(),
        )?;
        if requested.ids.is_empty() {
            return Ok(ObservedNodeRows {
                rows: BTreeMap::new(),
                _memory: None,
            });
        }
        let memory = self
            .row_memory
            .as_ref()
            .map(|budget| {
                budget.reserve(helix_planner::relational::allocation::btree_bytes::<
                    u64,
                    Option<CanonicalPropertyRow>,
                >(requested.ids.len()))
            })
            .transpose()?;
        let keys = &requested.keys;
        let request = crate::query_resources::properties::ReadRequest::new(
            keys.len(),
            self.row_memory.as_ref(),
        )?;
        self.row_memory.iter().for_each(|budget| {
            budget.record_reads(crate::query_resources::StorageReadUsage {
                multi_get_batches: 1,
                multi_get_keys: keys.len(),
                ..Default::default()
            })
        });
        let values = txn.multi_get(keys).await?;
        let mut decoded = requested
            .ids
            .iter()
            .copied()
            .zip(request.attach(values)?)
            .map(|(node_id, value)| {
                value
                    .map(CanonicalPropertyRow::decode_read)
                    .transpose()
                    .map(|row| (node_id, row))
            });
        let rows = if self.row_memory.is_some() {
            // Avoid FromIterator's extra sorting vector while all raw reads
            // and already decoded snapshots are live.
            decoded.try_fold(BTreeMap::new(), |mut rows, entry| {
                let (id, row) = entry?;
                rows.insert(id, row);
                Ok::<_, HelixDbError>(rows)
            })?
        } else {
            decoded.collect::<Result<BTreeMap<_, _>>>()?
        };
        Ok(ObservedNodeRows {
            rows,
            _memory: memory,
        })
    }

    /// Which `node_ids` exist in the transaction's view, its own writes
    /// included, taking no read dependency on their rows.
    ///
    /// A node a recorded read already answers, with no write to its row
    /// since, is not read again; the rest take one multi-get. Each answer is
    /// recorded in `index_context`, admitted before the read, and becomes a
    /// dependency at commit unless an adjacency merge covers it: see
    /// `ExistenceReads`.
    pub(super) async fn observe_node_existence(
        &self,
        txn: &impl crate::transaction::Mutation,
        index_context: &MutationIndexContext,
        node_ids: impl IntoIterator<Item = u64>,
    ) -> Result<ObservedNodeExistence> {
        let mut present = BTreeSet::new();
        let requested = super::observations::RowKeys::new(
            node_ids.into_iter().filter(|node_id| {
                match index_context.known_node_existence(*node_id) {
                    Some(exists) => {
                        if exists {
                            present.insert(*node_id);
                        }
                        false
                    }
                    None => true,
                }
            }),
            super::observations::Kind::Nodes,
            self.tenant_scope,
            self.row_memory.as_ref(),
        )?;
        if requested.ids.is_empty() {
            return Ok(ObservedNodeExistence { present });
        }
        index_context.admit_existence_reads(requested.ids.len())?;
        let request = crate::query_resources::properties::ReadRequest::new(
            requested.keys.len(),
            self.row_memory.as_ref(),
        )?;
        self.row_memory.iter().for_each(|budget| {
            budget.record_reads(crate::query_resources::StorageReadUsage {
                multi_get_batches: 1,
                multi_get_keys: requested.keys.len(),
                ..Default::default()
            })
        });
        let values = request.attach(txn.read_without_dependency(&requested.keys).await?)?;
        index_context.record_existence_reads(
            requested
                .ids
                .iter()
                .copied()
                .zip(values)
                .map(|(node_id, value)| (node_id, value.is_some()))
                .inspect(|(node_id, exists)| {
                    if *exists {
                        present.insert(*node_id);
                    }
                }),
        );
        Ok(ObservedNodeExistence { present })
    }

    /// One read of each node's row and adjacency row, stopping at the node
    /// that reaches [`DELETE_BATCH_PAIRS`].
    async fn observe_node_deletions(
        &self,
        txn: &impl crate::transaction::Mutation,
        node_ids: &[u64],
    ) -> Result<ObservedNodeDeletions> {
        let requested = super::observations::RowKeys::new(
            node_ids.iter().copied(),
            super::observations::Kind::NodeDeletions,
            self.tenant_scope,
            self.row_memory.as_ref(),
        )?;
        if requested.ids.is_empty() {
            return Ok(ObservedNodeDeletions {
                rows: BTreeMap::new(),
                pairs: BTreeSet::new(),
                covered: 0,
                _memory: None,
            });
        }
        let row_bytes = helix_planner::relational::allocation::btree_bytes::<
            u64,
            CanonicalPropertyRow,
        >(requested.ids.len());
        let mut memory = self
            .row_memory
            .as_ref()
            .map(|budget| budget.reserve(row_bytes))
            .transpose()?;
        let request = crate::query_resources::properties::ReadRequest::new(
            requested.keys.len(),
            self.row_memory.as_ref(),
        )?;
        self.row_memory.iter().for_each(|budget| {
            budget.record_reads(crate::query_resources::StorageReadUsage {
                multi_get_batches: 1,
                multi_get_keys: requested.keys.len(),
                ..Default::default()
            })
        });
        let mut values = request.attach(txn.multi_get(&requested.keys).await?)?;
        let mut rows = BTreeMap::new();
        let mut pairs = BTreeSet::new();
        let mut covered = 0;
        for node_id in requested.ids.iter().copied() {
            self.check_execution_deadline()?;
            let row = values.next().expect("each node has one row result");
            let adjacency = values.next().expect("each node has one adjacency result");
            covered += 1;
            let Some(row) = row else {
                continue;
            };
            rows.insert(node_id, CanonicalPropertyRow::decode_read(row)?);
            let Some(adjacency) = adjacency else {
                continue;
            };
            let edges = values::adjacency::decode_edges(adjacency.bytes())?;
            let added = usize::try_from(edges.nxts_out.len().saturating_add(edges.nxts_in.len()))
                .map_err(|_| HelixDbError::QueryMemoryLimitExceeded)?;
            memory
                .as_mut()
                .map(|memory| {
                    memory.resize(row_bytes.saturating_add(
                        helix_planner::relational::allocation::btree_bytes::<(u64, u64), ()>(
                            pairs.len().saturating_add(added),
                        ),
                    ))
                })
                .transpose()?;
            pairs.extend(
                edges
                    .iter_out()
                    .map(|to| (node_id, to))
                    .chain(edges.iter_in().map(|from| (from, node_id))),
            );
            if pairs.len() >= DELETE_BATCH_PAIRS {
                break;
            }
        }
        Ok(ObservedNodeDeletions {
            rows,
            pairs,
            covered,
            _memory: memory,
        })
    }

    /// Deletes `edges`, then `nodes`, both strictly ascending. A node without
    /// a row is skipped. Each batch makes one multi-get per dependency level,
    /// however many nodes it holds: node and adjacency rows, then pair rows,
    /// then edge rows, with no row read twice. It flushes topology once per
    /// [`DELETE_FLUSH_ROWS`] collected rows and once at its end.
    ///
    /// `check_attached` sees each batch's pairs before anything of that batch
    /// is staged. Edges of `edges` count as pair members until their batch
    /// deletes them. A refusal may follow staged earlier batches, so the
    /// caller must drop the transaction.
    ///
    /// Observation only reads, so a batch the memory budget refuses retries
    /// with half its nodes. One node may need all the memory it ever did.
    pub(super) async fn delete_elements<E: From<HelixDbError>>(
        &self,
        txn: &impl crate::transaction::Mutation,
        edges: &[u64],
        nodes: &[u64],
        check_attached: impl Fn(&PairMembers) -> std::result::Result<(), E>,
        index_context: &mut MutationIndexContext,
    ) -> std::result::Result<(), E> {
        assert!(
            edges.is_sorted_by(|a, b| a < b) && nodes.is_sorted_by(|a, b| a < b),
            "deletion targets are strictly ascending"
        );
        // Prior clauses may still own coalesced pair or adjacency changes,
        // and every observation below must include them.
        index_context.flush_topology(txn)?;
        let mut selected = edges;
        let mut remaining = nodes;
        let mut batch_size = NODE_DELETE_BATCH;
        loop {
            let batch = &remaining[..batch_size.min(remaining.len())];
            let refused = |error: &HelixDbError| {
                matches!(error, HelixDbError::QueryMemoryLimitExceeded) && batch.len() > 1
            };
            let observed = async {
                let ObservedNodeDeletions {
                    rows,
                    pairs,
                    covered,
                    _memory,
                } = self.observe_node_deletions(txn, batch).await?;
                let mut members = PairMembers::default();
                self.observe_pair_members(txn, pairs.iter().copied(), &mut members, index_context)
                    .await?;
                Ok::<_, HelixDbError>((rows, members, covered, _memory))
            }
            .await;
            let (rows, members, covered, _memory) = match observed {
                Err(error) if refused(&error) => {
                    batch_size = batch.len() / 2;
                    continue;
                }
                observed => observed?,
            };
            check_attached(&members)?;
            let mut observed_edges = match self
                .observe_edge_deletions(txn, selected.iter().copied(), members, index_context)
                .await
            {
                Err(error) if refused(&error) => {
                    batch_size = batch.len() / 2;
                    continue;
                }
                observed => observed?,
            };
            selected = &[];
            for edge_id in observed_edges.edge_ids() {
                self.check_execution_deadline()?;
                self.delete_edge_observed(
                    txn,
                    edge_id,
                    observed_edges.take(edge_id)?,
                    index_context,
                )
                .await?;
                if index_context.pending_topology_rows() >= DELETE_FLUSH_ROWS {
                    index_context.flush_topology(txn)?;
                }
            }
            let staged = rows.keys().copied().collect::<Vec<_>>();
            for (node_id, row) in rows {
                self.check_execution_deadline()?;
                let transition = GraphMutationTransition::delete(
                    self.tenant_scope,
                    GraphEntity::node(node_id),
                    row,
                );
                let properties = transition
                    .before()
                    .expect("a delete transition has a before row")
                    .properties();
                label_of(properties)
                    .map(|label| {
                        index_context.topology_mutations().remove_node_label(
                            self.tenant_scope,
                            label,
                            node_id,
                        )
                    })
                    .transpose()?;
                index_context.maintain_graph_indexes(transition, self.row_memory.as_ref())?;
                index_context.stage_property_row(
                    txn,
                    self.tenant_scope,
                    GraphEntity::node(node_id),
                    None,
                    self.row_memory.as_ref(),
                )?;
                if index_context.pending_topology_rows() >= DELETE_FLUSH_ROWS {
                    index_context.flush_topology(txn)?;
                }
            }
            // The tombstone is the last write to each adjacency row, so it
            // replaces this batch's deltas in the write batch.
            index_context.flush_topology(txn)?;
            staged
                .into_iter()
                .try_for_each(|node_id| {
                    txn.delete(self.storage_key(keys::DataKeyKind::Adjacency(
                        keys::AdjacencyKey::new(node_id),
                    )))
                })
                .map_err(HelixDbError::from)?;
            remaining = &remaining[covered..];
            if remaining.is_empty() {
                return Ok(());
            }
            // A cut batch shows what these nodes cost: start the next one
            // there instead of reading rows it would drop.
            batch_size = if covered < batch.len() {
                covered
            } else {
                batch_size.saturating_mul(2).min(NODE_DELETE_BATCH)
            };
        }
    }

    pub(super) async fn node_targets(&self, plan: &ir::NodeTargetPlan) -> Result<Vec<u64>> {
        match plan {
            ir::NodeTargetPlan::All => {
                self.scan_element_ids(exec::ElementKeyspace::NodeProperty, None)
                    .await
            }
            ir::NodeTargetPlan::Empty => Ok(Vec::new()),
            ir::NodeTargetPlan::PointIds { ids } => Ok(ids.as_ref().to_vec()),
            ir::NodeTargetPlan::FromParam { param } => self.param_ids(param),
            ir::NodeTargetPlan::FromVar { variable } => self.variable_nodes(variable),
        }
    }
}

#[cfg(test)]
mod tests;
