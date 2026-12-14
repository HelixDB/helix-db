//! Request-owned write transaction lifecycle for executable mutations.
//!
//! [`RequestWriteScopeState`] makes it impossible to retain an active request
//! transaction without its catalog snapshot and transaction-local vector-cache
//! writes. Canonical V2 generations remain in the transaction-owned family
//! mutation sets.
//!
//! Membership sets resolved in the request transaction stay cached across its
//! writes: each operation forgets only the sets whose node index footprint
//! its writes reached. Opening, committing, or aborting the transaction, and
//! isolated mutation scopes, forget every set. Committed pending search sets
//! ([`super::super::access::PendingSets`]) stay exact across every write of
//! the transaction and are forgotten at those same points.

use std::sync::Arc;

use crate::transaction::{CommitDurability, Mutation as _};

use super::super::runtime_context::{
    ActiveWriteTx, PendingCatalogFreshness, RequestWriteScopeState,
};
use super::*;

/// Temporarily extracted mutation state returned after one operation finishes.
pub(super) struct MutationWriteScope {
    pub(super) txn: crate::transaction::Owned,
    pub(super) index_context: MutationIndexContext,
    membership_marks: super::super::stream::MembershipMarks,
    request_scoped: bool,
}

impl<'db> ExecutionContext<'db> {
    /// Releases a planning-only catalog permit before operation-owned DDL.
    pub(in crate::execution::interpreter) fn discard_pending_catalog_freshness(&mut self) {
        self.pending_catalog_freshness = PendingCatalogFreshness::Consumed;
        self.release_read_catalog_permit_for_ddl();
    }

    /// Opens the request transaction before the first plan step.
    ///
    /// The transaction, catalog snapshot, and cache write set enter the request
    /// state together, so callers cannot observe partially initialized state.
    pub(in crate::execution::interpreter) async fn enable_request_write_scope(
        &mut self,
    ) -> Result<()> {
        assert!(
            matches!(self.request_write_scope, RequestWriteScopeState::Disabled),
            "a request write scope can only be enabled once"
        );
        let (txn, index_context) = self.begin_write_tx().await?;
        // Sets read before the transaction came from another snapshot.
        self.prepared_memberships.clear();
        self.pending_sets = Arc::default();
        self.request_write_scope = RequestWriteScopeState::Active(Box::new(ActiveWriteTx {
            txn,
            index_context,
            membership_marks: Default::default(),
        }));
        Ok(())
    }

    /// Drops any active transaction to abort the write request.
    pub(in crate::execution::interpreter) fn abort_request_write_scope(&mut self) {
        self.prepared_memberships.clear();
        self.pending_sets = Arc::default();
        self.request_write_scope = RequestWriteScopeState::Disabled;
    }

    /// Commits the active request transaction and its deferred cache effects.
    pub(in crate::execution::interpreter) async fn commit_request_write_scope(
        &mut self,
    ) -> Result<()> {
        // Later reads use another snapshot.
        self.prepared_memberships.clear();
        self.pending_sets = Arc::default();
        let state = std::mem::replace(
            &mut self.request_write_scope,
            RequestWriteScopeState::Disabled,
        );
        let active = match state {
            RequestWriteScopeState::Active(active) => *active,
            RequestWriteScopeState::Disabled => return Ok(()),
        };
        let timings = self.commit_write_tx(active).await?;
        self.commit_timings.add(timings);
        Ok(())
    }

    /// Opens the one snapshot transaction owned by the request scope.
    pub(super) async fn begin_write_tx(
        &mut self,
    ) -> Result<(crate::transaction::Owned, MutationIndexContext)> {
        self.check_execution_deadline()?;
        let catalog_freshness = std::mem::replace(
            &mut self.pending_catalog_freshness,
            PendingCatalogFreshness::Consumed,
        );
        let catalog_permit = match catalog_freshness {
            PendingCatalogFreshness::Prepared(proof) => self
                .db
                .consume_catalog_refresh_proof(proof, self.tenant_scope),
            PendingCatalogFreshness::Unverified | PendingCatalogFreshness::Consumed => None,
        };
        let catalog_permit = match catalog_permit {
            Some(permit) => permit,
            None => {
                let permit = self.db.index_catalog_scope_permit(self.tenant_scope).await;
                self.check_execution_deadline()?;
                self.db
                    .refresh_runtime_catalog_under(self.tenant_scope, &permit)
                    .await?;
                permit
            }
        };
        self.check_execution_deadline()?;
        let scope_permit = self.db.index_mutation_scope_permit(self.tenant_scope).await;
        self.check_execution_deadline()?;
        let writer = self.writer()?;
        let transaction = crate::transaction::Owned::begin(
            writer.db(),
            self.row_memory.as_ref(),
            writer.known_label_row_writes(),
        )
        .await?;
        self.check_execution_deadline()?;
        let mutation_catalog =
            crate::index_lifecycle::mutation_catalog::MutationIndexCatalog::load(
                &transaction,
                self.tenant_scope,
            )
            .await?;
        drop(catalog_permit);
        self.check_execution_deadline()?;
        let index_context = MutationIndexContext::new(
            scope_permit,
            mutation_catalog,
            self.tenant_scope,
            self.row_memory.as_ref(),
            transaction.label_rows(),
        );
        Ok((transaction, index_context))
    }

    /// Extracts active request state or begins an isolated mutation scope.
    ///
    /// Direct focused mutation calls that did not enable a request scope open an
    /// isolated transaction. Request execution already owns its transaction.
    pub(super) async fn take_or_begin_write_scope(&mut self) -> Result<MutationWriteScope> {
        let state = std::mem::replace(
            &mut self.request_write_scope,
            RequestWriteScopeState::Disabled,
        );
        match state {
            RequestWriteScopeState::Active(active) => Ok(MutationWriteScope {
                txn: active.txn,
                index_context: active.index_context,
                membership_marks: active.membership_marks,
                request_scoped: true,
            }),
            RequestWriteScopeState::Disabled => {
                let (txn, index_context) = self.begin_write_tx().await?;
                Ok(MutationWriteScope {
                    txn,
                    index_context,
                    membership_marks: Default::default(),
                    request_scoped: false,
                })
            }
        }
    }

    /// Returns request state to the ADT or commits an isolated mutation scope.
    ///
    /// Membership sets read in the request transaction stay exact unless this
    /// operation's writes reached their footprint, so only those are
    /// forgotten. An isolated scope read and committed its own snapshot,
    /// which may be newer than the view the cached sets came from, so it
    /// forgets every set. Only direct operation calls reach it: request
    /// execution opens its write scope first.
    pub(super) async fn finish_write_scope(&mut self, mut scope: MutationWriteScope) -> Result<()> {
        if scope.request_scoped {
            assert!(
                matches!(self.request_write_scope, RequestWriteScopeState::Disabled),
                "taken request write state must remain empty until returned"
            );
            self.prepared_memberships
                .forget_writes(&scope.index_context.take_node_index_writes());
            self.request_write_scope = RequestWriteScopeState::Active(Box::new(ActiveWriteTx {
                txn: scope.txn,
                index_context: scope.index_context,
                membership_marks: scope.membership_marks,
            }));
            return Ok(());
        }

        self.prepared_memberships.clear();
        self.pending_sets = Arc::default();
        let timings = self
            .commit_write_tx(ActiveWriteTx {
                txn: scope.txn,
                index_context: scope.index_context,
                membership_marks: scope.membership_marks,
            })
            .await?;
        self.commit_timings.add(timings);
        Ok(())
    }

    /// Which of `node_ids` exist in the request transaction, for a step that
    /// uses nothing else of their rows. See `ExistenceReads` for why this
    /// takes no read dependency.
    pub(in crate::execution::interpreter) async fn write_nodes_exist(
        &self,
        active: &ActiveWriteTx,
        node_ids: &[u64],
    ) -> Result<Vec<bool>> {
        let existing = self
            .observe_node_existence(&active.txn, &active.index_context, node_ids.iter().copied())
            .await?;
        Ok(node_ids
            .iter()
            .map(|node_id| existing.contains(*node_id))
            .collect())
    }

    /// Flushes only deferred families consumed by the next operation. Every
    /// executed step checks this, so a step needing no flush gets a ready
    /// future and the flush's large state is boxed only when it runs. Never
    /// inlined, so building that state stays out of the calling step's frame.
    #[inline(never)]
    pub(in crate::execution::interpreter) fn flush_required_mutations(
        &mut self,
        required: super::visibility::RequiredMutationVisibility,
    ) -> futures::future::Either<
        std::future::Ready<Result<()>>,
        futures::future::BoxFuture<'_, Result<()>>,
    > {
        if required.is_empty() || !self.request_write_scope.is_active() {
            return futures::future::Either::Left(std::future::ready(Ok(())));
        }
        futures::future::Either::Right(Box::pin(async move {
            let RequestWriteScopeState::Active(active) = &mut self.request_write_scope else {
                return Ok(());
            };
            if required.contains(super::visibility::DeferredMutationFamily::Topology) {
                active.index_context.flush_topology(&active.txn)?;
            }
            if required.contains(super::visibility::DeferredMutationFamily::Secondary) {
                active.index_context.flush_secondary(&active.txn).await?;
            }
            Ok(())
        }))
    }

    /// Preserves the production-linked conservative barrier oracle.
    #[cfg(test)]
    pub(in crate::execution::interpreter) async fn flush_active_index_mutations(
        &mut self,
    ) -> Result<()> {
        self.flush_required_mutations(super::visibility::RequiredMutationVisibility::all())
            .await
    }

    /// Commits graph rows, staged index rows, and queued vector/text
    /// operations in one atomic transaction, returning as the request's
    /// [`CommitDurability`] asks.
    ///
    /// Queued capacity is reserved for every touched index before commit and
    /// finalized only from the commit outcome; the index worker is woken once
    /// the enqueue is visible, durable or not.
    ///
    /// The finite commit completion only applies the commit, so its outcome,
    /// reservations and mutation permit settle as soon as it is visible. A
    /// durable request then waits for the durable sequence to pass its
    /// commit, without forcing a WAL upload, for at most its durable wait
    /// limit ([`crate::transaction::DURABLE_WAIT_LIMIT`]): past the commit boundary
    /// the request's deadline no longer applies, and a request that outlasts
    /// the limit fails with a timeout while its applied commit may still
    /// become durable. With nothing to write, it waits instead for the
    /// snapshot its response may rest on, within its deadline as well.
    ///
    /// Returns how long the commit took to become visible and, for a durable
    /// request, how long it then waited.
    pub(super) async fn commit_write_tx(
        &self,
        mut active: ActiveWriteTx,
    ) -> Result<crate::query_resources::CommitTimings> {
        let commit_started = std::time::Instant::now();
        active.index_context.prepare_topology(&active.txn)?;
        let uncovered = super::observations::RowKeys::new(
            active
                .index_context
                .take_uncovered_existence_reads(self.tenant_scope),
            super::observations::Kind::Nodes,
            self.tenant_scope,
            self.row_memory.as_ref(),
        )?;
        active.txn.mark_read(&uncovered.keys)?;
        active.index_context.prepare_secondary(&active.txn).await?;
        let staged_queue = active.index_context.finalize_queued(
            self.db.index_operand_limit(),
            self.db.active_text_mutation_limits(),
        )?;
        let ActiveWriteTx {
            txn, index_context, ..
        } = active;
        let prepared_index_context = index_context.into_prepared()?;
        // Reserve every touched index atomically, then stage one blind
        // operand per queue key in the same transaction as the graph change.
        // A request dropped before the commit starts drops the reservation,
        // which releases it as aborted.
        let mut queue_changes = crate::index_lifecycle::queue::shared::QueueChanges::default();
        let mut reservation = if staged_queue.is_empty() {
            None
        } else {
            let reservation = staged_queue
                .reserve(self.db.index_operation_backlog(), &txn)
                .await?;
            for staged in staged_queue.operands {
                self.db.index_queue_store().stage_enqueue(
                    &txn,
                    &mut queue_changes,
                    staged.target,
                    staged.operand,
                    &staged.operations,
                )?;
            }
            Some(reservation)
        };
        let durability = self.commit_durability;
        let snapshot_sequence = txn.snapshot_sequence();
        // Commit runs in this request's task but may outlive it: a request
        // dropped mid-commit hands the rest to a spawned task, so the queue
        // reservation is always settled from the commit outcome. The
        // completion retains the exact runtime and mutation permit until
        // finalization. The tracker owns no task handles, so this Arc creates
        // no ownership cycle.
        let db = HelixDB {
            inner: std::sync::Arc::clone(&self.db.inner),
        };
        let complete = async move {
            let crate::HelixStorage::Writer(writer) = db.storage() else {
                unreachable!("a prepared write retains its original writer runtime");
            };
            if let Some(reservation) = reservation.as_mut() {
                reservation.begin_commit();
            }
            // Registered right before the commit, so a search whose snapshot
            // may hold it waits until its changes are recorded.
            let queue = db.index_queue_store().shared().begin_commit(queue_changes);
            let committed = match txn.commit(CommitDurability::Applied).await {
                Ok(committed) => committed,
                Err(error) => {
                    // Only a definite conflict proves nothing committed; any
                    // other failure keeps the capacity charged until
                    // reconciliation, and the shared views unsettled until
                    // then (marked after the ledger, which settles them).
                    if error.kind() == slatedb::ErrorKind::Transaction {
                        if let Some(reservation) = reservation {
                            reservation.aborted();
                        }
                        queue.aborted();
                    } else {
                        if let Some(reservation) = reservation {
                            reservation.uncertain();
                        }
                        queue.uncertain();
                    }
                    return Err(prepared_index_context
                        .classify_commit_error(writer.db(), error)
                        .await);
                }
            };
            let sequence = committed.map(|handle| handle.seqnum());
            match sequence {
                Some(sequence) => queue.applied(sequence),
                // Nothing to write applied nothing.
                None => queue.aborted(),
            }
            let Some(reservation) = reservation else {
                return Ok(sequence);
            };
            reservation.committed();
            db.wake_index_worker().await;
            Ok(sequence)
        };
        let complete = match self.row_memory.as_ref() {
            Some(budget) => futures::future::Either::Left(budget.admitted_future(complete)?),
            None => futures::future::Either::Right(complete),
        };
        let committed = self.db.inner.commit_completions.run(complete)?.await?;
        let commit = Some(commit_started.elapsed());
        if durability == CommitDurability::Applied {
            return Ok(crate::query_resources::CommitTimings {
                commit,
                durable: None,
                substring: None,
            });
        }
        let crate::HelixStorage::Writer(writer) = self.db.storage() else {
            unreachable!("a prepared write retains its original writer runtime");
        };
        let durable_through = |sequence| async move {
            crate::transaction::await_durable_through(writer.db(), sequence)
                .await
                .map_err(HelixDbError::from_storage_commit)
        };
        let durable_started = std::time::Instant::now();
        match committed {
            Some(sequence) => {
                crate::execution_control::ExecutionControl::from_timeout(self.durable_wait_limit)
                    .run(durable_through(sequence))
                    .await
            }
            None => {
                self.execution_control
                    .run_within(self.durable_wait_limit, durable_through(snapshot_sequence))
                    .await
            }
        }?;
        Ok(crate::query_resources::CommitTimings {
            commit,
            durable: Some(durable_started.elapsed()),
            substring: None,
        })
    }
}

#[cfg(test)]
mod additional_tests;
