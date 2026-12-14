//! Test entry points into the outbox and a driver wrapper for test steps.

use async_trait::async_trait;

use super::*;

/// Atomically stores the next canonical state, operation, and runnable pointer.
///
/// Starting a later operation deletes the exact prior terminal operation in
/// the same transaction, retaining at most one operation per logical index.
pub(crate) async fn enqueue_operation(
    db: &Db,
    scope: DataScope,
    expected: ExpectedCanonicalRevision,
    next_index: &IndexRecordV2,
    operation: &IndexOperationRecord,
) -> Result<()> {
    let transaction = db.begin(IsolationLevel::SerializableSnapshot)?;
    stage_operation(&transaction, scope, expected, next_index, operation).await?;
    transaction.commit().await?;
    Ok(())
}

/// Runs one claimed physical step and commits its checkpoint atomically.
pub(crate) async fn execute_claimed_step(
    db: &Db,
    claimed: &ClaimedOperation,
    driver: &dyn IndexOperationDriver,
    limits: SearchIndexBatchLimits,
    now_unix_millis: u64,
) -> Result<CommittedOperationStep> {
    Ok(execute_claimed_step_with_evidence(
        db,
        claimed,
        driver,
        limits,
        now_unix_millis,
        ClaimContinuation::Release,
        // A fixture that steps by hand has no retirer to tell.
        &dropped::Registry::default(),
    )
    .await?
    .evidence
    .outcome)
}

/// Convergently ensures a retained operation is runnable and returns its
/// resulting public status source record.
pub(crate) async fn retry_operation(
    db: &Db,
    scope: DataScope,
    operation_id: IndexOperationId,
) -> Result<IndexOperationRecord> {
    let execution_control = execution_control::ExecutionControl::unlimited();
    retry_operation_with_control(db, scope, operation_id, &execution_control).await
}

/// Converts a constructing BUILD into abort cleanup, or converges on an
/// already-aborting/aborted BUILD with the same operation ID.
pub(crate) async fn abort_operation(
    db: &Db,
    scope: DataScope,
    operation_id: IndexOperationId,
) -> Result<IndexOperationRecord> {
    let execution_control = execution_control::ExecutionControl::unlimited();
    abort_operation_with_control(db, scope, operation_id, &execution_control).await
}

/// Test driver that commits `writes` after `inner` stages a step and before
/// the outbox commits it, as a foreground write inside the step's window.
pub(crate) struct WriteDuringStepDriver<'a> {
    pub(crate) inner: &'a dyn IndexOperationDriver,
    pub(crate) writes: Vec<(Bytes, Bytes)>,
}

#[async_trait]
impl IndexOperationDriver for WriteDuringStepDriver<'_> {
    fn family(&self) -> IndexOperationFamily {
        self.inner.family()
    }

    async fn acquire_generation_ownership(
        &self,
        scope: DataScope,
        operation: &IndexOperationRecord,
    ) -> Box<dyn IndexOperationStepPermit> {
        self.inner
            .acquire_generation_ownership(scope, operation)
            .await
    }

    async fn prepare_step(
        &self,
        db: &Db,
        scope: DataScope,
        operation: &IndexOperationRecord,
        limits: SearchIndexBatchLimits,
    ) -> Result<PreparedIndexOperationStep> {
        self.inner.prepare_step(db, scope, operation, limits).await
    }

    async fn step(
        &self,
        db: &Db,
        transaction: &DbTransaction,
        scope: DataScope,
        operation: &IndexOperationRecord,
        limits: SearchIndexBatchLimits,
    ) -> Result<IndexOperationStepExecution> {
        let execution = self
            .inner
            .step(db, transaction, scope, operation, limits)
            .await?;
        for (key, value) in &self.writes {
            db.put(key, value).await?;
        }
        Ok(execution)
    }

    async fn after_commit(
        &self,
        scope: DataScope,
        index: &IndexRecordV2,
        operation: &IndexOperationRecord,
        committed: CommittedOperationStep,
        state: Option<CommittedStepState>,
    ) {
        self.inner
            .after_commit(scope, index, operation, committed, state)
            .await;
    }
}
