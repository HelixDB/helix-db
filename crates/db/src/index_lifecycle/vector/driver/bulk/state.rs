//! Where one operation's bulk build stands in this process, and the moves
//! of a step from one state to the next.

use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;

use super::super::{progressed_build, source_row, VectorStepResult};
use super::discard::{discard, DiscardResume};
use super::memory::{
    build_bytes, Admission, MemoryReservation, Reserved, WriteAhead, GROWTH_SLACK_BYTES,
};
use super::parking::{Turn, WakeAllOnDrop, WakeOnDrop};
use super::prepare::{prepare, LinkedGraph, Preparation, Prepared, Starting};
use super::reports::{Activity, PreparationProgress};
use super::source::source_blocker;
use super::write::{gives_up, GraphSlot, StepFailure, Unlinks, Writing, Written};
use super::{blocks, BulkBuilds, ScanOutcome, ScanStep, Stepped};
use crate::config::VectorBulkBuildMemory;
use crate::encoding::v2::values::property::view;
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::outbox::{IndexOperationStepResult, StepCounters};
use crate::index_lifecycle::{
    BulkBuildAttempts, BulkBuildProgress, IndexEntityId, IndexOperationBlocker, IndexOperationId,
    OperationCounters, SourceScanProgress, VectorBuildPath, VectorBuildStage, VectorBulkBuildWait,
    VectorPhysicalIndexId, VectorPhysicalLayout, VectorSerialBuildReason,
};
use crate::search::vector::{BulkParameters, Distance, VectorIndexConfig};

/// The scan stage an operation stores: one of the two whose steps run here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::index_lifecycle::vector::driver) enum StoredScan {
    /// The serial scan's stage, which every build is created at. Nothing a
    /// bulk attempt wrote is stored under it.
    Serial(SourceScanProgress),
    /// The bulk build's stage.
    Bulk(BulkBuildProgress),
}

impl StoredScan {
    /// The scan progress either stage holds.
    pub(super) fn progress(&self) -> &SourceScanProgress {
        match self {
            Self::Serial(progress) | Self::Bulk(BulkBuildProgress { scan: progress, .. }) => {
                progress
            }
        }
    }

    /// Bulk attempts started for the operation: none under the serial stage.
    pub(super) fn attempts(&self) -> Option<BulkBuildAttempts> {
        match self {
            Self::Serial(_) => None,
            Self::Bulk(progress) => Some(progress.attempts),
        }
    }

    /// Whether exactly `attempt` is stored.
    pub(super) fn is_bulk(&self, attempt: &BulkBuildProgress) -> bool {
        match self {
            Self::Serial(_) => false,
            Self::Bulk(progress) => progress == attempt,
        }
    }

    /// Whether the serial stage is stored with nothing read: the stage a
    /// build that left the bulk path stores.
    pub(super) fn is_unstarted(&self) -> bool {
        match self {
            Self::Serial(progress) => progress.cursor.is_none(),
            Self::Bulk(_) => false,
        }
    }

    /// The stage as it is stored.
    pub(super) fn stage(&self) -> VectorBuildStage {
        match self {
            Self::Serial(progress) => VectorBuildStage::Scan(progress.clone()),
            Self::Bulk(progress) => VectorBuildStage::BulkBuild(progress.clone()),
        }
    }
}

/// The scan of `progress`'s source with nothing read: no cursor and no
/// counters.
pub(super) fn scan_from_start(progress: &SourceScanProgress) -> SourceScanProgress {
    SourceScanProgress {
        inclusive_upper_bound: progress.inclusive_upper_bound.clone(),
        cursor: None,
        counters: OperationCounters::default(),
    }
}

/// What of a bulk attempt failed where a serial scan may not.
#[derive(Debug, Clone, Copy)]
enum Failed {
    /// The attempt itself: a defect of the bulk path.
    Attempt,
    /// The upload of the attempt's count, which storage refused for good:
    /// the attempt never started.
    CountUpload,
}

/// Why a build blocks once it has left the bulk stage.
pub(super) enum Blocking {
    /// The source row of `entity_id` at `key`, if it still blocks when the
    /// blocking step reads it: with the blocker the serial scan would give
    /// it, or else `otherwise`, the blocker of a row the serial scan reads
    /// and no step could store.
    Row {
        key: Bytes,
        entity_id: IndexEntityId,
        otherwise: Option<IndexOperationBlocker>,
    },
    /// No source row decides it: no step can store the graph's metadata
    /// row.
    Unconditional(IndexOperationBlocker),
    /// The build failed: the outbox records the failure as the blocker.
    Failure(HelixDbError),
}

/// What a build does once nothing of its generation is stored.
pub(super) enum AfterDiscard {
    /// It starts another attempt, or scans serially.
    Attempt,
    /// It scans serially, for this reason: its bulk attempt failed where a
    /// serial scan may not ([`BulkBuilds::fall_back`]), or its source
    /// changed too much to finish in bulk ([`gives_up`]).
    Serial(VectorSerialBuildReason),
    /// It stores the serial stage and blocks.
    Block(Blocking),
}

/// Where one operation's scan stands in this process.
#[derive(Default)]
pub(super) enum BuildState {
    /// No step of this process has looked at the scan yet.
    #[default]
    Undecided,
    /// The generation's rows are deleted until a step finds none.
    Discarding {
        physical_index_id: VectorPhysicalIndexId,
        resume: Option<DiscardResume>,
        /// Rows the committed steps of this process deleted.
        deleted: u64,
        then: AfterDiscard,
    },
    /// Nothing of the generation is stored; the build waits its turn for
    /// passes 1 and 2, and then for its memory.
    Fresh {
        physical_index_id: VectorPhysicalIndexId,
        /// The stage stored while nothing of the generation is.
        stored: StoredScan,
        /// Whether the source is known to hold the vectors a bulk build is
        /// started for, as far as its first rows tell.
        probed: bool,
        /// What the build holds, which says what its last step found it
        /// waiting for.
        held: Held,
    },
    Starting(Box<Starting>),
    Preparing(Preparation),
    Writing(Box<Writing>),
    /// The build committed the serial stage without a cursor, with nothing
    /// stored, and blocks in its next step.
    Blocking(Blocking),
    /// The serial scan runs every remaining step, and nothing a bulk attempt
    /// wrote is stored.
    Serial,
}

impl BuildState {
    /// A build that deletes what its generation's namespace stores, from the
    /// start, and then does `then`.
    fn discarding(physical_index_id: VectorPhysicalIndexId, then: AfterDiscard) -> Self {
        Self::Discarding {
            physical_index_id,
            resume: None,
            deleted: 0,
            then,
        }
    }

    /// Whether what this process holds in this state is still what `stored`
    /// says. A state that is not was overtaken by something else that moved
    /// the scan, an unreported commit or another process, which may have
    /// stored rows; the build decides again from what is stored.
    fn holds(&self, stored: &StoredScan) -> bool {
        match self {
            Self::Undecided | Self::Serial => true,
            // Only the bulk stage has rows to delete.
            Self::Discarding { .. } => matches!(stored, StoredScan::Bulk(_)),
            // The scan the build was to start.
            Self::Fresh { stored: held, .. } => held == stored,
            // An attempt whose count did not land never started.
            Self::Starting(starting) => stored.is_bulk(&starting.attempt),
            Self::Preparing(preparation) => stored.is_bulk(&preparation.attempt),
            // The stored rows are discarded where the graph is left behind.
            Self::Writing(writing) => stored.is_bulk(&writing.committed),
            Self::Blocking(_) => stored.is_unstarted(),
        }
    }

    /// What the status reports of a build in this state.
    pub(super) fn activity(&self) -> Option<Activity> {
        match self {
            Self::Undecided | Self::Blocking(_) | Self::Serial => None,
            Self::Discarding { deleted, .. } => Some(Activity::Discarding {
                rows_deleted: *deleted,
            }),
            Self::Fresh { held, .. } => held.waiting_for().map(Activity::Waiting),
            Self::Starting(starting) => Some(Activity::Preparing(Arc::clone(&starting.progress))),
            Self::Preparing(preparation) => {
                Some(Activity::Preparing(Arc::clone(&preparation.progress)))
            }
            Self::Writing(writing) => Some(Activity::Writing {
                nodes_written: u64::from(writing.position),
                nodes: u64::from(writing.nodes),
                paused_for_write_buffer: writing.paused,
            }),
        }
    }
}

/// What a build that has nothing stored holds while it waits to start.
pub(super) enum Held {
    /// Nothing, and no step has found it waiting.
    Nothing,
    /// Nothing: another build has the turn for passes 1 and 2.
    AwaitingTurn,
    /// The turn: running builds hold the memory it needs.
    Turn(Turn),
}

impl Held {
    /// What the build waits for, if a step found it waiting.
    fn waiting_for(&self) -> Option<VectorBulkBuildWait> {
        match self {
            Self::Nothing => None,
            Self::AwaitingTurn => Some(VectorBulkBuildWait::Turn),
            Self::Turn(_) => Some(VectorBulkBuildWait::Memory),
        }
    }
}

/// What a build that has nothing stored does next.
pub(super) enum Begun {
    /// It waits, parked, for what its [`Held`] says.
    Waiting,
    /// It moves to this state within the same step.
    Next(BuildState),
    /// The step commits this stage, whose scan is at its start, and the
    /// build is in this state if the commit lands.
    Commit(VectorBuildStage, BuildState),
}

impl BulkBuilds {
    /// Moves `state` until the step has an outcome.
    pub(super) async fn advance<D: Distance>(
        &self,
        step: &ScanStep<'_>,
        state: &mut BuildState,
    ) -> Result<Stepped> {
        let operation_id = step.operation.operation_id();
        let ran = |result: VectorStepResult| Ok(Stepped::Ran(ScanOutcome::Bulk(Box::new(result))));
        'steps: loop {
            if !state.holds(step.stored) {
                *state = BuildState::Undecided;
            }
            let next = match &mut *state {
                BuildState::Serial => {
                    return Ok(Stepped::Ran(match step.stored {
                        StoredScan::Serial(progress) => ScanOutcome::Serial {
                            progress: progress.clone(),
                            counters: StepCounters::Continued,
                        },
                        StoredScan::Bulk(progress) => ScanOutcome::Serial {
                            progress: scan_from_start(&progress.scan),
                            counters: StepCounters::Restarted,
                        },
                    }));
                }
                BuildState::Undecided => self.decide(step),
                BuildState::Discarding {
                    physical_index_id,
                    resume,
                    ..
                } => match step.stored {
                    StoredScan::Serial(_) => Err(HelixDbError::InvariantViolation(
                        "a discarding bulk vector build is held under the serial stage".to_string(),
                    )),
                    StoredScan::Bulk(stored) => {
                        let discarded =
                            discard::<D>(step, stored, *physical_index_id, resume.as_ref()).await;
                        let discarded = self.seam.bulk_discard_fault().map_or(discarded, Err);
                        match discarded {
                            Ok(Some(result)) => return ran(result),
                            // A build whose rows cannot be deleted cannot
                            // leave the bulk stage: the failure is returned
                            // under it. The build stays as it is, with what
                            // it does once the rows are gone, so the step's
                            // retry goes on deleting and does not start
                            // another attempt instead.
                            Err(error) => return Err(error),
                            Ok(None) => {
                                let BuildState::Discarding {
                                    physical_index_id,
                                    then,
                                    ..
                                } = std::mem::take(&mut *state)
                                else {
                                    continue;
                                };
                                match then {
                                    AfterDiscard::Attempt => Ok(BuildState::Fresh {
                                        physical_index_id,
                                        stored: step.stored.clone(),
                                        probed: false,
                                        held: Held::Nothing,
                                    }),
                                    AfterDiscard::Serial(reason) => {
                                        Ok(self.serial(operation_id, reason))
                                    }
                                    // Nothing is stored: the serial stage
                                    // may be, and the next step blocks under
                                    // it.
                                    AfterDiscard::Block(blocking) => {
                                        *state = BuildState::Blocking(blocking);
                                        return ran(VectorStepResult::ordinary(progressed_build(
                                            VectorBuildStage::Scan(scan_from_start(&stored.scan)),
                                        ))
                                        .with_counters(StepCounters::Restarted));
                                    }
                                }
                            }
                        }
                    }
                },
                BuildState::Fresh {
                    physical_index_id,
                    probed,
                    held,
                    ..
                } => {
                    let waited_for = held.waiting_for();
                    match self
                        .begin::<D>(step, *physical_index_id, probed, held)
                        .await
                    {
                        Ok(Begun::Waiting) => {
                            let waiting_for = held.waiting_for();
                            if waiting_for != waited_for {
                                tracing::info!(
                                    operation_id = %operation_id.as_uuid(),
                                    ?waiting_for,
                                    "bulk vector build waits"
                                );
                            }
                            return Ok(Stepped::Parked);
                        }
                        Ok(Begun::Next(next)) => Ok(next),
                        Ok(Begun::Commit(stage, next)) => {
                            *state = next;
                            return ran(VectorStepResult::ordinary(progressed_build(stage))
                                .with_counters(StepCounters::Restarted));
                        }
                        Err(error) => Err(error),
                    }
                }
                BuildState::Starting(_) => {
                    // The count must outlive this process before the attempt
                    // can end it, and a progressed step does not wait for its
                    // WAL upload. An upload the outbox retries leaves the
                    // attempt as it is, to start at the next step; any other
                    // failure is the attempt's.
                    let flushed = step.db.flush().await.map_err(HelixDbError::from);
                    let flushed = self.seam.bulk_flush_fault().map_or(flushed, Err);
                    match flushed {
                        Ok(()) => {}
                        Err(error) if !blocks(&error) => return Err(error),
                        // Storage refused the upload for good. The attempt
                        // cannot start, and the stored count names it, so
                        // the build leaves the bulk stage for a serial scan,
                        // which meets the same storage.
                        Err(error) => {
                            return self.fell_back(step, state, error, Failed::CountUpload);
                        }
                    }
                    let BuildState::Starting(starting) = std::mem::take(&mut *state) else {
                        continue 'steps;
                    };
                    let Starting {
                        attempt,
                        parameters,
                        reserved,
                        turn,
                        source,
                        progress,
                    } = *starting;
                    let cancelled = Arc::new(AtomicBool::new(false));
                    let (sender, done) = tokio::sync::oneshot::channel();
                    let wake = WakeOnDrop {
                        parking: Arc::clone(&self.parking),
                        operation_id,
                    };
                    let preparing = prepare::<D>(
                        source,
                        parameters,
                        self.tuning,
                        reserved,
                        turn,
                        Arc::clone(&cancelled),
                        Arc::clone(&progress),
                    );
                    let task = tokio::spawn(async move {
                        // Dropped last, after the outcome is sent or its
                        // sender is gone: the woken step finds either.
                        let _wake = wake;
                        let sender = sender;
                        // Nobody receives once the build was dropped.
                        let _ = sender.send(preparing.await);
                    });
                    Ok(BuildState::Preparing(Preparation {
                        task,
                        done,
                        cancelled,
                        attempt,
                        progress,
                    }))
                }
                BuildState::Preparing(preparation) => {
                    // Parked before the look: the passes wake the operation
                    // when they end.
                    self.parking.park(operation_id);
                    let prepared = match preparation.done.try_recv() {
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                            return Ok(Stepped::Parked);
                        }
                        Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                            Err(HelixDbError::InvariantViolation(
                                "bulk vector build preparation stopped without an outcome"
                                    .to_string(),
                            ))
                        }
                        Ok(prepared) => prepared,
                    };
                    // The passes ended, so every outcome replaces the state.
                    match prepared {
                        Ok(Prepared::Serial(reason)) => Ok(self.serial(operation_id, reason)),
                        Ok(Prepared::Blocked { key, entity_id }) => {
                            let blocker = source_blocker(step, &key, entity_id).await;
                            let blocker = self.seam.bulk_row_read_fault().map_or(blocker, Err);
                            let pending = match blocker {
                                Ok(blocker) => Ok(blocker.is_some()),
                                // The row cannot be read for now. The block
                                // stays pending: the blocking step reads the
                                // row again, where dropping it would cost
                                // another read of the whole source.
                                Err(error) if !blocks(&error) => Ok(true),
                                Err(error) => Err(error),
                            };
                            match pending {
                                Ok(true) => self.leave(
                                    step,
                                    Blocking::Row {
                                        key,
                                        entity_id,
                                        otherwise: None,
                                    },
                                ),
                                // The row was repaired or deleted since the
                                // pass read it: the source is read again, by
                                // another attempt.
                                Ok(false) => Ok(BuildState::Undecided),
                                Err(error) => Err(error),
                            }
                        }
                        // A scan that found nothing to index is finished, with
                        // the counters a serial scan of the same rows ends at.
                        Ok(Prepared::Empty { read }) => {
                            self.reports.record(operation_id, VectorBuildPath::Bulk);
                            *state = BuildState::Undecided;
                            return ran(VectorStepResult::ordinary(progressed_build(
                                source_row::scan_finished(OperationCounters {
                                    entities: read.entities,
                                    input_bytes: read.input_bytes,
                                    ..OperationCounters::default()
                                }),
                            )));
                        }
                        Ok(Prepared::Linked {
                            graph,
                            reservation,
                            write_ahead,
                        }) => {
                            self.reports.record(operation_id, VectorBuildPath::Bulk);
                            Ok(BuildState::Writing(Box::new(Writing {
                                nodes: graph.len() as u32,
                                graph: GraphSlot::Whole(graph),
                                journal: Vec::new(),
                                committed: preparation.attempt.clone(),
                                position: 0,
                                step_input_bytes: 0,
                                write_ahead,
                                flushing: None,
                                paused: false,
                                started: Instant::now(),
                                unlink: self.unlink,
                                unlinks: Unlinks::default(),
                                longest_step: Duration::ZERO,
                                _reservation: reservation,
                            })))
                        }
                        Err(error) => Err(error),
                    }
                }
                BuildState::Writing(writing) => 'writing: {
                    if writing.write_ahead == WriteAhead::Windowed {
                        // Parked before the look: the flush wakes the
                        // operation when it ends.
                        self.parking.park(operation_id);
                        match self.pace(step, writing) {
                            Ok(true) => writing.paused = false,
                            Ok(false) => {
                                writing.paused = true;
                                return Ok(Stepped::Parked);
                            }
                            // A failure the outbox retries leaves the build
                            // where it is.
                            Err(error) if !blocks(&error) => return Err(error),
                            Err(error) => break 'writing Err(error),
                        }
                    }
                    let Unlinks {
                        nodes,
                        passed,
                        time,
                    } = writing.unlinks;
                    if gives_up(writing.nodes, passed, nodes, writing.unlink.judged_after) {
                        tracing::warn!(
                            operation_id = %operation_id.as_uuid(),
                            nodes = writing.nodes,
                            nodes_passed = passed,
                            nodes_unlinked = nodes,
                            unlink_ms = time.as_millis() as u64,
                            longest_step_ms = writing.longest_step.as_millis() as u64,
                            "bulk vector build's source changed too much to finish in bulk: \
                             the attempt is discarded and the build scans serially"
                        );
                        break 'writing self
                            .give_up(step, VectorSerialBuildReason::TooManyRowsChanged);
                    }
                    let GraphSlot::Whole(mut graph) =
                        std::mem::replace(&mut writing.graph, GraphSlot::Taken)
                    else {
                        // An unlink stopped part-way: the stored rows are
                        // discarded.
                        break 'writing Ok(BuildState::Undecided);
                    };
                    // The graph's own kernel picks the distance, so no step
                    // can read it as another's.
                    let stepped = match &mut graph {
                        LinkedGraph::Cosine(graph) => self.write(step, graph, writing).await,
                        LinkedGraph::Euclidean(graph) => self.write(step, graph, writing).await,
                        LinkedGraph::Manhattan(graph) => self.write(step, graph, writing).await,
                    };
                    match stepped {
                        // The graph is gone with the failure.
                        Err(StepFailure::Torn(error)) => Err(error),
                        Err(StepFailure::Intact(error)) => {
                            writing.graph = GraphSlot::Whole(graph);
                            // A failure the outbox retries leaves the build
                            // where it is.
                            if !blocks(&error) {
                                return Err(error);
                            }
                            Err(error)
                        }
                        Ok(Written::Step(result)) => {
                            writing.graph = GraphSlot::Whole(graph);
                            return ran(*result);
                        }
                        // The step staged nothing, so the same step begins
                        // to delete what the earlier ones stored.
                        Ok(Written::Blocked(blocking)) => self.leave(step, blocking),
                    }
                }
                BuildState::Blocking(blocking) => {
                    // A row blocks only while it is still what it was, so it
                    // is read first: a read the outbox retries leaves the
                    // block pending for the step's retry, where dropping it
                    // would start another attempt.
                    let row = match blocking {
                        Blocking::Row { key, .. } => {
                            self.seam.bulk_row_read_fault().map_or(Ok(()), Err)?;
                            step.transaction.get(&*key).await?
                        }
                        Blocking::Unconditional(_) | Blocking::Failure(_) => None,
                    };
                    let BuildState::Blocking(blocking) = std::mem::take(&mut *state) else {
                        continue;
                    };
                    match blocking {
                        Blocking::Failure(error) => return Err(error),
                        Blocking::Unconditional(blocker) => {
                            return ran(VectorStepResult::ordinary(
                                IndexOperationStepResult::Blocked(blocker),
                            ));
                        }
                        Blocking::Row {
                            key,
                            entity_id,
                            otherwise,
                        } => {
                            let Some(value) = row else {
                                continue;
                            };
                            let Some(blocker) = source_row::document(
                                step.definition,
                                step.limits.max_input_bytes().get(),
                                entity_id,
                                source_row::input_bytes(&key, &value),
                                &value,
                                &mut view::Scratch::new(),
                            )
                            .err()
                            .or(otherwise) else {
                                continue;
                            };
                            return ran(VectorStepResult::ordinary(
                                IndexOperationStepResult::Blocked(blocker),
                            ));
                        }
                    }
                }
            };
            match next {
                Ok(next) => *state = next,
                // A failure the outbox retries, or that ends the process's
                // hold on the database, changes nothing stored: the build
                // starts from the stored stage again.
                Err(error) if !blocks(&error) => {
                    *state = BuildState::Undecided;
                    return Err(error);
                }
                // The failure would block the operation.
                Err(error) => return self.fell_back(step, state, error, Failed::Attempt),
            }
        }
    }

    /// The outcome of a step in which the build's bulk attempt failed with
    /// `error`, which would block the operation. The step may have staged
    /// rows, so it commits nothing and reports a transient failure; the
    /// next ones delete what is stored and scan serially
    /// ([`Self::fall_back`]).
    fn fell_back(
        &self,
        step: &ScanStep<'_>,
        state: &mut BuildState,
        error: HelixDbError,
        failed: Failed,
    ) -> Result<Stepped> {
        match self.fall_back(step, error, failed) {
            Ok(falling_back) => {
                *state = falling_back;
                Ok(Stepped::Ran(ScanOutcome::Bulk(Box::new(
                    VectorStepResult::ordinary(IndexOperationStepResult::TransientFailure),
                ))))
            }
            Err(error) => {
                *state = BuildState::Undecided;
                Err(error)
            }
        }
    }

    fn serial(
        &self,
        operation_id: IndexOperationId,
        reason: VectorSerialBuildReason,
    ) -> BuildState {
        self.reports
            .record(operation_id, VectorBuildPath::Serial(reason));
        tracing::info!(
            operation_id = %operation_id.as_uuid(),
            ?reason,
            "vector build scans serially"
        );
        BuildState::Serial
    }

    /// The state of a build that must block for `blocking`: under the bulk
    /// stage it first deletes what is stored and returns to the serial
    /// stage, and under the serial stage, where nothing of a bulk attempt is
    /// stored, it blocks in this step.
    fn leave(&self, step: &ScanStep<'_>, blocking: Blocking) -> Result<BuildState> {
        match step.stored {
            StoredScan::Serial(_) => Ok(BuildState::Blocking(blocking)),
            StoredScan::Bulk(_) => Ok(BuildState::discarding(
                step.bulk_namespace()?,
                AfterDiscard::Block(blocking),
            )),
        }
    }

    /// The state of a build that gives its bulk attempt up for a serial scan
    /// with `reason`, though nothing failed: it deletes what the attempt
    /// stored and scans serially at once, in this process, without another
    /// attempt.
    fn give_up(&self, step: &ScanStep<'_>, reason: VectorSerialBuildReason) -> Result<BuildState> {
        Ok(BuildState::discarding(
            step.bulk_namespace()?,
            AfterDiscard::Serial(reason),
        ))
    }

    /// The state of a build whose bulk attempt failed with `error`, which
    /// would block the operation: nothing a serial scan does went wrong, so
    /// the build deletes what the attempt stored and scans serially at once,
    /// in this process, without another attempt. The serial scan finishes
    /// the build, or fails for itself and blocks under its own stage.
    ///
    /// A failure of the bulk path is a defect, logged as one. Trying again
    /// would likely fail the same way: a construction thread that panics on
    /// this source does so every time, and an operator's retry of a blocked
    /// build would start at attempt one and repeat it, so the index could
    /// not be built until bulk builds were turned off. An upload of the
    /// attempt's count that storage refuses is no defect of this path and is
    /// logged for what it is ([`Failed`]).
    ///
    /// Returns the failure itself where the build cannot leave the bulk
    /// stage: its record names no unpartitioned generation to delete from.
    fn fall_back(
        &self,
        step: &ScanStep<'_>,
        error: HelixDbError,
        failed: Failed,
    ) -> Result<BuildState> {
        let operation_id = step.operation.operation_id();
        let falling_back = match (step.stored, step.bulk_namespace()) {
            // Nothing of a bulk attempt is stored under the serial stage.
            (StoredScan::Serial(_), _) => {
                self.serial(operation_id, VectorSerialBuildReason::BulkAttemptFailed)
            }
            (StoredScan::Bulk(_), Ok(physical_index_id)) => BuildState::discarding(
                physical_index_id,
                AfterDiscard::Serial(VectorSerialBuildReason::BulkAttemptFailed),
            ),
            (StoredScan::Bulk(_), Err(_)) => return Err(error),
        };
        match failed {
            Failed::Attempt => tracing::error!(
                operation_id = %operation_id.as_uuid(),
                %error,
                "bulk vector build failed where a serial build may not: this is a defect. \
                 The attempt is discarded and the build scans serially"
            ),
            Failed::CountUpload => tracing::warn!(
                operation_id = %operation_id.as_uuid(),
                %error,
                "storage refused the upload of a bulk vector build's attempt count: \
                 the attempt does not start and the build scans serially"
            ),
        }
        Ok(falling_back)
    }

    /// The state of a build whose serial scan, taking it over from the bulk
    /// stage, failed with `error`, which would block the operation: it
    /// leaves the bulk stage first, and the failure is returned from the
    /// serial stage. Returns the failure itself where the build cannot
    /// leave: the serial stage is stored already, so the failure blocks
    /// under it, or the stored rows cannot be deleted.
    pub(super) fn failed(&self, step: &ScanStep<'_>, error: HelixDbError) -> Result<BuildState> {
        let operation_id = step.operation.operation_id();
        let (StoredScan::Bulk(_), Ok(physical_index_id)) = (step.stored, step.bulk_namespace())
        else {
            return Err(error);
        };
        tracing::warn!(
            operation_id = %operation_id.as_uuid(),
            %error,
            "vector build's serial scan failed: it leaves the bulk stage before the failure blocks it"
        );
        Ok(BuildState::discarding(
            physical_index_id,
            AfterDiscard::Block(Blocking::Failure(error)),
        ))
    }

    /// Chooses what a scan this process has not run a step of does first,
    /// from the stage alone.
    ///
    /// The serial stage with a cursor is a serial scan to continue, and
    /// without one a build nothing is stored for. Whatever the bulk stage
    /// left stored is no use to this process, which holds no graph: it is
    /// deleted before anything else.
    fn decide(&self, step: &ScanStep<'_>) -> Result<BuildState> {
        let operation_id = step.operation.operation_id();
        match step.stored {
            StoredScan::Serial(progress) => Ok(match step.layout {
                VectorPhysicalLayout::Partitioned => {
                    self.serial(operation_id, VectorSerialBuildReason::TenantPartitioned)
                }
                VectorPhysicalLayout::Unpartitioned { .. } if progress.cursor.is_some() => {
                    self.serial(operation_id, VectorSerialBuildReason::ResumedSerialScan)
                }
                VectorPhysicalLayout::Unpartitioned { physical_index_id } => BuildState::Fresh {
                    physical_index_id,
                    stored: step.stored.clone(),
                    probed: false,
                    held: Held::Nothing,
                },
            }),
            StoredScan::Bulk(_) => Ok(BuildState::discarding(
                step.bulk_namespace()?,
                AfterDiscard::Attempt,
            )),
        }
    }

    /// Starts an attempt at a generation that has nothing stored, or takes
    /// the build off the bulk path.
    ///
    /// An attempt starts by committing the bulk stage with its count
    /// ([`Begun::Commit`]), once the build holds its turn, which it keeps in
    /// `held` across the steps that find it waiting, and its memory.
    /// `probed` keeps across those steps that the source's first rows were
    /// read.
    async fn begin<D: Distance>(
        &self,
        step: &ScanStep<'_>,
        physical_index_id: VectorPhysicalIndexId,
        probed: &mut bool,
        held: &mut Held,
    ) -> Result<Begun> {
        let operation_id = step.operation.operation_id();
        if self.tuning.memory() == VectorBulkBuildMemory::Off {
            return Ok(match step.stored {
                StoredScan::Serial(_) => Begun::Next(
                    self.serial(operation_id, VectorSerialBuildReason::BulkBuildsDisabled),
                ),
                // The way back for an operator: the serial stage is stored
                // whatever the source holds, and the next step scans under
                // it. No attempt can start in between, so the build cannot
                // come back here.
                StoredScan::Bulk(stored) => {
                    tracing::info!(
                        operation_id = %operation_id.as_uuid(),
                        attempts = stored.attempts.get(),
                        "bulk vector builds are off: the build returns to its serial stage"
                    );
                    Begun::Commit(
                        VectorBuildStage::Scan(scan_from_start(&stored.scan)),
                        BuildState::Undecided,
                    )
                }
            });
        }
        // The count this attempt would be stored with.
        let attempts = match step.stored.attempts() {
            None => BulkBuildAttempts::FIRST,
            Some(started) => {
                let Some(next) = started
                    .next()
                    .filter(|_| started.get() < BulkBuildAttempts::LIMIT)
                else {
                    tracing::warn!(
                        operation_id = %operation_id.as_uuid(),
                        attempts = started.get(),
                        "no bulk attempt of the vector build stored its graph"
                    );
                    return Ok(Begun::Next(self.serial(
                        operation_id,
                        VectorSerialBuildReason::EarlierAttemptsFailed,
                    )));
                };
                next
            }
        };
        let handle = step.generation::<D>(physical_index_id)?;
        let config = VectorIndexConfig::from_v2_definition(
            step.definition,
            handle.generation().physical_name(),
        );
        let parameters = BulkParameters::try_from_config(&config)?;
        // The label's members now, in the snapshot the attempt would read:
        // exactly the rows its memory is reserved for.
        let source = step.source(self.read_run, &self.seam).await?;
        let rows = source.members.len();
        // A source too small for a bulk build is found out before the build
        // waits for a turn or for memory, so it never queues behind another.
        let min_vectors = self.tuning.min_vectors().max(1);
        if rows < min_vectors || (!*probed && source.holds_fewer_vectors_than(min_vectors).await?) {
            return Ok(Begun::Next(
                self.serial(operation_id, VectorSerialBuildReason::TooFewVectors),
            ));
        }
        *probed = true;
        // `BulkGraph::construct` takes fewer than `u32::MAX` vectors.
        if rows >= u64::from(u32::MAX) {
            return Ok(Begun::Next(
                self.serial(operation_id, VectorSerialBuildReason::OverMemoryBudget),
            ));
        }
        // Parked before each look, so the release of what the build waits
        // for wakes it; the step clears the entry when it does not wait.
        self.parking.park(operation_id);
        let turn = match std::mem::replace(held, Held::AwaitingTurn) {
            Held::Turn(turn) => turn,
            Held::Nothing | Held::AwaitingTurn => {
                let Ok(permit) = Arc::clone(&self.preparing).try_acquire_owned() else {
                    return Ok(Begun::Waiting);
                };
                Turn {
                    _permit: permit,
                    _woken: WakeAllOnDrop(Arc::clone(&self.parking)),
                }
            }
        };
        let bytes_per_vector = parameters
            .bytes_per_vector::<D>(step.definition.dimension() as usize)
            .saturating_add(GROWTH_SLACK_BYTES);
        let reserve = |write_ahead| {
            MemoryReservation::admit(
                &self.memory,
                build_bytes(
                    bytes_per_vector,
                    rows,
                    self.memory.write_allowance(write_ahead),
                ),
            )
        };
        // The whole write buffer where it fits now, else two windows of it.
        let (reservation, write_ahead) = match reserve(WriteAhead::Unbounded) {
            Admission::Reserved(reservation) => (reservation, WriteAhead::Unbounded),
            Admission::Busy | Admission::Refused { .. } => match reserve(WriteAhead::Windowed) {
                Admission::Reserved(reservation) => (reservation, WriteAhead::Windowed),
                Admission::Busy => {
                    *held = Held::Turn(turn);
                    return Ok(Begun::Waiting);
                }
                Admission::Refused {
                    budget_bytes,
                    capacity_bytes,
                } => {
                    // What an operator needs to size the machine or the
                    // budget: the status says only that the build is serial.
                    tracing::info!(
                        operation_id = %operation_id.as_uuid(),
                        label_members = rows,
                        needed_bytes = build_bytes(
                            bytes_per_vector,
                            rows,
                            self.memory.write_allowance(WriteAhead::Windowed),
                        ),
                        budget_bytes,
                        capacity_bytes,
                        "bulk vector build does not fit its memory budget"
                    );
                    return Ok(Begun::Next(
                        self.serial(operation_id, VectorSerialBuildReason::OverMemoryBudget),
                    ));
                }
            },
        };
        tracing::info!(
            operation_id = %operation_id.as_uuid(),
            attempt = attempts.get(),
            attempt_limit = BulkBuildAttempts::LIMIT,
            label_members = rows,
            reserved_bytes = reservation.bytes,
            budget_bytes = reservation.budget_bytes,
            rest_bytes = ?reservation.rest_bytes,
            ?write_ahead,
            "bulk vector build reserved its memory"
        );
        let attempt = BulkBuildProgress {
            scan: scan_from_start(step.stored.progress()),
            attempts,
        };
        Ok(Begun::Commit(
            VectorBuildStage::BulkBuild(attempt.clone()),
            BuildState::Starting(Box::new(Starting {
                attempt,
                parameters,
                reserved: Reserved {
                    reservation,
                    bytes_per_vector,
                    write_bytes: self.memory.write_allowance(write_ahead),
                    write_ahead,
                },
                turn,
                progress: Arc::new(PreparationProgress {
                    members: rows,
                    ..PreparationProgress::default()
                }),
                source,
            })),
        ))
    }
}
