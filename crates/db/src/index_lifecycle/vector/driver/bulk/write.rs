//! Pass 3: the steps that store the linked graph, the unlinks of changed
//! sources, and the pacing of writes against SlateDB's flushes.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use slatedb::{DbTransaction, IsolationLevel};

use super::super::planner::{
    lifecycle_write_measurement, AppliedStateTransition, VectorBatchAccounting, VectorPlanTarget,
};
use super::super::rows::{measurement_error, operation_error, stage_applied};
use super::super::{progressed_build, source_row, VectorStepResult};
use super::memory::{MemoryReservation, WriteAhead};
use super::parking::WakeOnDrop;
use super::prepare::LinkedGraph;
use super::source::SOURCE_FETCH_TASKS;
use super::state::Blocking;
use super::{BulkBuildCommit, BulkBuilds, ScanStep};
use crate::config::IndexLifecycleScanTuning;
use crate::encoding::v2::values::property::view;
use crate::encoding::NodeId;
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::label_source::{self, LabelRead, LabelSource};
use crate::index_lifecycle::outbox::{CommittedStepState, StepCounters, VectorPlanningUsage};
use crate::index_lifecycle::vector::VectorIndexedDocument;
use crate::index_lifecycle::{
    BulkBuildProgress, IndexCursor, IndexEntityId, OperationCounters, SourceScanProgress,
    VectorBuildStage,
};
use crate::search::vector::{
    BulkGraph, BulkVectors, Distance, LinkChange, MeasuredVectorTransaction, VectorIndex,
    VectorIndexConfig, VectorWriteRecorder,
};
use crate::transaction::recording;

/// Most threads that plan the node rows of one pass-3 step.
pub(super) const STAGING_THREADS: usize = 4;

/// Fewest nodes of a pass-3 step that are worth a planning thread.
pub(super) const NODES_PER_STAGING_THREAD: usize = 32;

/// Time one pass-3 step spends unlinking before it ends.
///
/// An unlink runs on the step's task, which holds the family's lane and the
/// operation's claim, and costs from milliseconds to tens of them with the
/// dimension ([`BulkGraph::unlink`]). A step always makes its first unlink
/// and makes no other once this much time went into them, so a step's
/// unlinks take this long and one unlink more, whatever the dimension.
pub(super) const UNLINK_STEP_TIME: Duration = Duration::from_millis(250);

/// Unlinks a write pass makes before it judges whether its source changed
/// too much to finish in bulk ([`gives_up`]): enough for the share it has
/// seen to stand for the rest, and few enough to cost seconds.
pub(super) const UNLINKS_BEFORE_JUDGING: u32 = 1_024;

/// A write pass gives its attempt up once the nodes it still has to pass
/// hold, at the share it has unlinked so far, more unlinks than one in this
/// many of the graph's nodes (see "Source changes" in the module
/// documentation for the measurements behind an eighth).
const GIVES_UP_PER_NODES: u32 = 8;

/// The graph of a build in pass 3.
pub(super) enum GraphSlot {
    /// The graph the stored rows were planned from.
    Whole(LinkedGraph),
    /// A step holds the graph, or an unlink failed or panicked part-way and
    /// took it along: no later step can read a graph in that state.
    Taken,
}

/// Pass 3 of one build.
pub(super) struct Writing {
    pub(super) graph: GraphSlot,
    /// Nodes the graph was linked with.
    pub(super) nodes: u32,
    /// Link changes of unlinked nodes not yet confirmed stored, oldest first.
    pub(super) journal: Vec<LinkChange>,
    /// The stage the stored rows match.
    pub(super) committed: BulkBuildProgress,
    /// First node the stored rows do not cover: every node below it is stored
    /// or unlinked.
    pub(super) position: u32,
    /// Source bytes the last step admitted, which sizes the next step's scan.
    pub(super) step_input_bytes: u64,
    pub(super) write_ahead: WriteAhead,
    /// The flush a pacing build started and has not seen end.
    pub(super) flushing:
        Option<tokio::sync::oneshot::Receiver<std::result::Result<(), slatedb::Error>>>,
    /// Whether the last step wrote nothing because the memtables were full.
    pub(super) paused: bool,
    pub(super) started: Instant,
    pub(super) unlink: UnlinkBounds,
    /// What the pass has unlinked, as of its last step.
    pub(super) unlinks: Unlinks,
    /// The longest a step of the pass has taken.
    pub(super) longest_step: Duration,
    pub(super) _reservation: MemoryReservation,
}

/// What unlinking may cost a build's write pass.
#[derive(Debug, Clone, Copy)]
pub(super) struct UnlinkBounds {
    /// [`UNLINK_STEP_TIME`].
    pub(super) step_time: Duration,
    /// [`UNLINKS_BEFORE_JUDGING`].
    pub(super) judged_after: u32,
}

/// The unlinks of a write pass.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Unlinks {
    /// Nodes the pass unlinked.
    pub(super) nodes: u32,
    /// Nodes the pass had read the entities of, or found them gone, when it
    /// last unlinked: every unlinked node is one of them.
    pub(super) passed: u32,
    /// Time the unlinks took.
    pub(super) time: Duration,
}

/// Whether a write pass that unlinked `unlinked` of the first `passed` of
/// its graph's `nodes` gives its attempt up for a serial scan.
///
/// It does once it has made `judged_after` unlinks and the nodes it has not
/// passed would hold, at the share it unlinked so far, more unlinks than one
/// in [`GIVES_UP_PER_NODES`] of the graph's nodes: finishing in bulk would
/// then cost more than the serial scan it falls back to. What the pass has
/// spent already does not count, so a pass with few nodes left finishes
/// however many of the others it unlinked.
pub(super) fn gives_up(nodes: u32, passed: u32, unlinked: u32, judged_after: u32) -> bool {
    let left = nodes.saturating_sub(passed);
    unlinked >= judged_after.max(1)
        && u128::from(unlinked) * u128::from(left) * u128::from(GIVES_UP_PER_NODES)
            > u128::from(nodes) * u128::from(passed)
}

impl BulkBuilds {
    /// One pass-3 step, with the time it took.
    ///
    /// A step that panics (a staging thread that does not start or panics,
    /// an invariant of the graph that does not hold) fails as a torn one: the
    /// graph is not used again, and the failure is the bulk attempt's, which
    /// takes the build to a serial scan. Left to unwind, the panic would end
    /// the worker's cycle, and a panic that repeats would cost every attempt
    /// the build has before the serial scan took over.
    pub(super) async fn write<D: Distance>(
        &self,
        step: &ScanStep<'_>,
        graph: &mut BulkGraph<D>,
        writing: &mut Writing,
    ) -> std::result::Result<Written, StepFailure> {
        use futures::FutureExt;
        let started = Instant::now();
        let stepped = std::panic::AssertUnwindSafe(async {
            self.seam.before_bulk_write();
            write_step(step, graph, writing).await
        })
        .catch_unwind()
        .await
        .unwrap_or_else(|panic| {
            let message = panic
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("a panic without a message");
            Err(StepFailure::Torn(HelixDbError::InvariantViolation(
                format!("bulk vector write step panicked: {message}"),
            )))
        });
        writing.longest_step = writing.longest_step.max(started.elapsed());
        stepped
    }

    /// Whether a build that paces its writes may write another step: the
    /// memtables, whoever filled them, hold less than two windows.
    ///
    /// Collects a flush that ended and starts one once the memtables hold a
    /// window. `false` leaves a flush in flight, which wakes the operation.
    pub(super) fn pace(&self, step: &ScanStep<'_>, writing: &mut Writing) -> Result<bool> {
        let flushed = writing.flushing.as_mut().map(|flush| flush.try_recv());
        match flushed {
            None | Some(Err(tokio::sync::oneshot::error::TryRecvError::Empty)) => {}
            Some(Ok(flushed)) => {
                writing.flushing = None;
                flushed?;
            }
            Some(Err(tokio::sync::oneshot::error::TryRecvError::Closed)) => {
                writing.flushing = None;
                return Err(HelixDbError::InvariantViolation(
                    "bulk vector build flush stopped without an outcome".to_string(),
                ));
            }
        }
        let unflushed = step.db.unflushed_bytes()?;
        let buffered = (unflushed.active_memtable_bytes as u64)
            .saturating_add(unflushed.immutable_memtable_bytes as u64);
        if buffered < self.write_window_bytes {
            return Ok(true);
        }
        if writing.flushing.is_none() {
            let (sender, flushed) = tokio::sync::oneshot::channel();
            let wake = WakeOnDrop {
                parking: Arc::clone(&self.parking),
                operation_id: step.operation.operation_id(),
            };
            let db = step.db.clone();
            tokio::spawn(async move {
                let _wake = wake;
                let sender = sender;
                let _ = sender.send(
                    db.flush_with_options(slatedb::config::FlushOptions {
                        flush_type: slatedb::config::FlushType::MemTable,
                    })
                    .await,
                );
            });
            writing.flushing = Some(flushed);
        }
        Ok(buffered < 2 * self.write_window_bytes)
    }
}

/// Why a pass-3 step stopped before the graph was stored.
enum Halt {
    /// The step's limits are reached; the next step continues.
    BatchFull,
    /// The step staged nothing and the build must block.
    Blocked(Blocking),
    Failed(HelixDbError),
    /// An unlink failed part-way: the graph no longer matches the stored
    /// rows.
    Torn(HelixDbError),
}

impl From<HelixDbError> for Halt {
    fn from(error: HelixDbError) -> Self {
        Self::Failed(error)
    }
}

impl From<slatedb::Error> for Halt {
    fn from(error: slatedb::Error) -> Self {
        Self::Failed(error.into())
    }
}

/// Why a pass-3 step failed.
pub(super) enum StepFailure {
    /// The graph and the stored rows are as the last confirmed step left
    /// them.
    Intact(HelixDbError),
    /// An unlink failed part-way, so the graph must not be used again.
    Torn(HelixDbError),
}

impl From<HelixDbError> for StepFailure {
    fn from(error: HelixDbError) -> Self {
        Self::Intact(error)
    }
}

impl From<slatedb::Error> for StepFailure {
    fn from(error: slatedb::Error) -> Self {
        Self::Intact(error.into())
    }
}

/// One source row a pass-3 step read.
struct ReadRow {
    key: Bytes,
    input_bytes: u64,
    /// Graph position once the row is admitted.
    position: u32,
    /// The node the row stores and its entity; a row without one stores
    /// nothing.
    node: Option<(u32, IndexEntityId, VectorIndexedDocument)>,
}

/// How a pass-3 step's read ended.
enum ReadEnd {
    /// The step's limits ended it: the scan resumes behind the last row the
    /// step admits.
    Limits,
    /// The source paused behind this cursor with members left: every id up
    /// to it is read or holds no row, and the nodes of those are unlinked.
    Paused(IndexCursor),
    /// The source and the graph both ended.
    Finished,
}

/// What a pass-3 step read before it staged a node.
struct SourceRead {
    rows: Vec<ReadRow>,
    /// Graph position once every row is admitted: past the nodes unlinked
    /// behind the last row.
    position: u32,
    end: ReadEnd,
}

/// One pass-3 step's view of its build.
struct WriteBatch<'a, D: Distance> {
    step: &'a ScanStep<'a>,
    index: VectorIndex<D>,
    config: VectorIndexConfig,
    target: VectorPlanTarget<'a>,
    /// Snapshot transaction that takes every staged vector row and is never
    /// committed; rows reach `step.transaction` only as admitted plans.
    planning: &'a DbTransaction,
    /// Records the journal and metadata rows staged into `planning`.
    write: MeasuredVectorTransaction<'a>,
    /// Admitted node plans, which `write` does not record.
    nodes: recording::WriteMeasurement,
    graph: &'a mut BulkGraph<D>,
    journal: &'a mut Vec<LinkChange>,
    accounting: VectorBatchAccounting,
    cursor: Option<IndexCursor>,
    position: u32,
    journal_applied: usize,
    /// Unlinks the step made, and the time they took.
    unlinked: usize,
    unlink_time: Duration,
    unlink_step_time: Duration,
    /// First node the step's read has not decided on, as far as the step
    /// knows: the nodes before it are staged, left to a later step with
    /// their rows, or unlinked, and every node the step unlinked is one of
    /// them even when its read failed afterwards.
    reached: u32,
}

impl<D: Distance> WriteBatch<'_, D> {
    /// Every vector write the step has staged, with `unrecorded` for a node
    /// plan `write` did not record.
    ///
    /// Node plans, journal rows and the metadata row never share a key. Two
    /// journal entries of one stored neighbor stage its row twice, and the
    /// sum counts both, which only fills the step sooner.
    fn cumulative(
        &self,
        unrecorded: recording::WriteMeasurement,
    ) -> std::result::Result<recording::WriteMeasurement, Halt> {
        let recorded = self.write.measurement().map_err(measurement_error)?;
        Ok(recording::WriteMeasurement::from_exact_parts(
            recorded
                .operations()
                .saturating_add(self.nodes.operations())
                .saturating_add(unrecorded.operations()),
            recorded
                .encoded_bytes()
                .saturating_add(self.nodes.encoded_bytes())
                .saturating_add(unrecorded.encoded_bytes()),
        ))
    }

    /// Applies `plan` and the `lifecycle` (operations, bytes) staged beside
    /// it to the step's transaction if the step's limits admit `cumulative`,
    /// the step's vector writes with this plan, and returns the plan's bytes.
    ///
    /// A plan no step can admit blocks unconditionally; a caller that plans
    /// for a source row names the row instead ([`Self::for_row`]).
    fn admit(
        &self,
        plan: recording::PlannedWrites,
        cumulative: recording::WriteMeasurement,
        lifecycle: (u64, u64),
        entity_id: IndexEntityId,
    ) -> std::result::Result<u64, Halt> {
        let bytes = plan.measurement().encoded_bytes();
        match source_row::admission(
            &self.accounting,
            self.step.definition.element_kind(),
            entity_id,
            bytes,
            cumulative,
            lifecycle.0,
            lifecycle.1,
        ) {
            source_row::Admission::Admit => {
                plan.apply_to(self.step.transaction)?;
                Ok(bytes)
            }
            source_row::Admission::BatchFull => Err(Halt::BatchFull),
            source_row::Admission::Blocked(blocker) => {
                Err(Halt::Blocked(Blocking::Unconditional(blocker)))
            }
        }
    }

    /// The halt of a plan made for the source row of `entity_id` at `key`:
    /// one no step can admit blocks for as long as that row is there.
    fn for_row(halt: Halt, key: Bytes, entity_id: IndexEntityId) -> Halt {
        match halt {
            Halt::Blocked(Blocking::Unconditional(blocker)) => Halt::Blocked(Blocking::Row {
                key,
                entity_id,
                otherwise: Some(blocker),
            }),
            halt @ (Halt::BatchFull
            | Halt::Blocked(Blocking::Row { .. } | Blocking::Failure(_))
            | Halt::Failed(_)
            | Halt::Torn(_)) => halt,
        }
    }

    /// Stages again the rows that journal entries changed for nodes already
    /// stored. A node not yet stored is staged with its current links when
    /// the scan reaches it, which is why the step stages no node before its
    /// last unlink.
    fn restage_journal(&mut self) -> std::result::Result<(), Halt> {
        // Imperative: each admitted change moves the limits the next meets.
        loop {
            let Some(change) = self.journal.get(self.journal_applied).copied() else {
                return Ok(());
            };
            if change.source < self.position && !self.graph.is_unlinked(change.source) {
                let checkpoint = self.write.checkpoint();
                self.index
                    .stage_bulk_link_change(&self.write, self.graph, change)?;
                let plan = self
                    .write
                    .plan_since(checkpoint)
                    .map_err(measurement_error)?;
                let cumulative = self.cumulative(recording::WriteMeasurement::zero())?;
                let entity_id = IndexEntityId::new(self.graph.entity_id(change.source));
                let bytes = self
                    .admit(plan, cumulative, (0, 0), entity_id)
                    .map_err(|halt| {
                        Self::for_row(
                            halt,
                            label_source::source_key(
                                self.step.scope,
                                self.step.definition.element_kind(),
                                entity_id.get(),
                            ),
                            entity_id,
                        )
                    })?;
                self.accounting.admit_vector_writes(cumulative, bytes);
            }
            self.journal_applied += 1;
        }
    }

    /// Unlinks, in memory, every node from `position` up to `before`, or to
    /// the end of the graph: the scan passed where their entities were.
    /// Returns whether it got there within the step's unlink allowance
    /// ([`Self::unlink`]).
    fn unlink_absent(
        &mut self,
        position: &mut u32,
        before: Option<NodeId>,
    ) -> std::result::Result<bool, Halt> {
        let end = before.map_or(self.graph.len() as u32, |entity_id| {
            self.graph
                .position(entity_id)
                .unwrap_or_else(|following| following)
        });
        while *position < end {
            if !self.graph.is_unlinked(*position) && !self.unlink(*position)? {
                return Ok(false);
            }
            *position += 1;
        }
        Ok(true)
    }

    /// Unlinks `node`, in memory, if the step's unlink allowance has room,
    /// and returns whether it did. A failure leaves the graph torn.
    ///
    /// An unlink runs here, on the step's task, and costs milliseconds
    /// ([`BulkGraph::unlink`]). A step makes its first unlink whatever it
    /// costs, so every step that meets one moves on, and another only while
    /// it has made fewer than the entities it may read and spent less than
    /// [`UNLINK_STEP_TIME`] on them: whether the node's entity is gone or
    /// holds another vector.
    fn unlink(&mut self, node: u32) -> std::result::Result<bool, Halt> {
        let room = self.unlinked == 0
            || (self.unlinked < self.step.limits.max_entities().get()
                && self.unlink_time < self.unlink_step_time);
        if !room {
            return Ok(false);
        }
        let started = Instant::now();
        self.graph.unlink(node, self.journal).map_err(Halt::Torn)?;
        self.unlink_time += started.elapsed();
        self.unlinked += 1;
        // Whatever becomes of the step's read, the pass has passed the node.
        self.reached = self.reached.max(node + 1);
        Ok(true)
    }

    /// Reads the next rows of the step's source, which holds at most the
    /// step's entities, under its input limit, and unlinks every node whose
    /// entity is gone or no longer holds the vector it was linked for.
    ///
    /// Nothing is staged and only the graph and the journal change, so a row
    /// read here and not admitted afterwards is read again by the next step,
    /// which finds its unlinks already made.
    async fn read(
        &mut self,
        mut rows: Option<LabelSource<'_, DbTransaction>>,
    ) -> std::result::Result<SourceRead, Halt> {
        let step = self.step;
        let kind = step.definition.element_kind();
        let mut scratch = view::Scratch::new();
        // Counts rows as they are read; `self.accounting` counts them as they
        // are admitted.
        let mut reading = VectorBatchAccounting::new(OperationCounters::default(), step.limits);
        let mut read = SourceRead {
            rows: Vec::new(),
            position: self.position,
            end: ReadEnd::Limits,
        };
        // Bytes the vector rows of the nodes read so far hold at least.
        let mut vector_bytes = 0_u64;
        // Imperative: every row moves the limits and the graph position.
        loop {
            // A source with no member left ends like an exhausted one.
            let ended = match rows.as_mut() {
                None => LabelRead::Exhausted,
                Some(rows) => rows.next().await?,
            };
            let row = match ended {
                LabelRead::Row(row) => row,
                LabelRead::Exhausted => {
                    if self.unlink_absent(&mut read.position, None)? {
                        read.end = ReadEnd::Finished;
                    }
                    return Ok(read);
                }
                // Every id up to the cursor that gave no row holds none.
                LabelRead::Paused(cursor) => {
                    let passed = label_source::cursor_id(step.scope, kind, cursor.as_bytes())?;
                    let reached = match passed.checked_add(1) {
                        Some(next) => self.unlink_absent(&mut read.position, Some(next))?,
                        None => self.unlink_absent(&mut read.position, None)?,
                    };
                    if reached {
                        read.end = ReadEnd::Paused(cursor);
                    }
                    return Ok(read);
                }
            };
            let entity_id = row.entity_id;
            let input_bytes = source_row::input_bytes(&row.key, &row.value);
            let Ok(document) = source_row::document(
                step.definition,
                reading.input_room(),
                entity_id,
                input_bytes,
                &row.value,
                &mut scratch,
            ) else {
                // A row blocks only a step that has nothing to commit, and
                // the blocking step finds its blocker again.
                if !(read.rows.is_empty() && self.accounting.nothing_staged()) {
                    return Ok(read);
                }
                return Err(Halt::Blocked(Blocking::Row {
                    key: row.key,
                    entity_id,
                    otherwise: None,
                }));
            };
            if !self.unlink_absent(&mut read.position, Some(entity_id.get()))? {
                return Ok(read);
            }
            // The row's node, unless the pass has passed it already. Every
            // node behind the position is stored or unlinked, and a stored
            // one's row is behind the cursor, so this one was unlinked: its
            // entity was gone when the pass got there. A step can end behind
            // such nodes with its cursor still before their ids, when its
            // unlinks run out among them or at the row after them, and the
            // entity can be a member again before the next step reads on.
            // It is then a row with no node to store, as one that appeared
            // after pass 1: the write that brought it back queued its
            // operation.
            let node = match self.graph.position(entity_id.get()).ok() {
                Some(node) if node < read.position => {
                    if !self.graph.is_unlinked(node) {
                        return Err(Halt::Failed(HelixDbError::InvariantViolation(
                            "bulk vector write position passed a linked source entity".to_string(),
                        )));
                    }
                    None
                }
                node => node,
            };
            // An entity that appeared or changed after pass 1 read the source
            // has a queued operation that indexes it after activation.
            let current = node.zip(document).filter(|(node, document)| {
                !self.graph.is_unlinked(*node)
                    && BulkVectors::<D>::source_hash(document.vector())
                        == self.graph.source_hash(*node)
            });
            // A node whose unlink the step has no room for ends the read: the
            // next step reads its row again.
            let unlinked = node
                .filter(|node| current.is_none() && !self.graph.is_unlinked(*node))
                .map(|node| self.unlink(node))
                .transpose()?;
            if unlinked == Some(false) {
                return Ok(read);
            }
            // A vector row holds its vector, so nodes past this bound cannot
            // be admitted and are left to the next step unstaged.
            vector_bytes =
                vector_bytes.saturating_add(current.as_ref().map_or(0, |(_, document)| {
                    std::mem::size_of_val(document.vector()) as u64
                }));
            if vector_bytes > step.limits.max_output_bytes().get()
                && read.rows.iter().any(|row| row.node.is_some())
            {
                return Ok(read);
            }
            reading.admit(input_bytes, recording::WriteMeasurement::zero(), 0, 0, 0)?;
            read.position = node.map_or(read.position, |node| node + 1);
            read.rows.push(ReadRow {
                key: row.key,
                input_bytes,
                position: read.position,
                node: current.map(|(node, document)| (node, entity_id, document)),
            });
        }
    }

    /// Plans the rows of every node `read` holds, in row order, on up to
    /// [`STAGING_THREADS`] threads.
    ///
    /// A node's rows depend on the graph and its vector alone and nothing
    /// unlinks while this runs, so the plans are the ones one thread makes.
    fn plan(&self, read: &SourceRead) -> Result<Vec<recording::PlannedWrites>> {
        let nodes = read
            .rows
            .iter()
            .filter_map(|row| row.node.as_ref())
            .map(|(node, _, document)| (*node, document.vector()))
            .collect::<Vec<_>>();
        let threads = STAGING_THREADS
            .min(nodes.len() / NODES_PER_STAGING_THREAD)
            .max(1);
        let (index, planning, graph) = (&self.index, self.planning, &*self.graph);
        let plan = |nodes: &[(u32, &[f32])]| {
            // Writes reach `planning` only to be measured; each thread records
            // its own.
            let write = VectorWriteRecorder::new().bind(planning);
            nodes
                .iter()
                .map(|&(node, vector)| {
                    let checkpoint = write.checkpoint();
                    index.stage_bulk_node(&write, graph, node, vector)?;
                    write.plan_since(checkpoint).map_err(measurement_error)
                })
                .collect::<Result<Vec<_>>>()
        };
        let plan = &plan;
        // Scoped threads on the step's own task: a step's nodes take
        // milliseconds to plan, as they did on one thread.
        std::thread::scope(|scope| {
            let mut chunks = nodes.chunks(nodes.len().div_ceil(threads).max(1));
            let first = chunks.next();
            let spawned = chunks
                .map(|chunk| scope.spawn(move || plan(chunk)))
                .collect::<Vec<_>>();
            first
                .map(plan)
                .into_iter()
                .chain(
                    spawned
                        .into_iter()
                        // A staging thread's panic is the step's, which
                        // fails for it ([`BulkBuilds::write`]).
                        .map(|worker| {
                            worker
                                .join()
                                .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                        }),
                )
                .try_fold(Vec::with_capacity(nodes.len()), |mut plans, planned| {
                    plans.extend(planned?);
                    Ok(plans)
                })
        })
    }

    /// Stores nodes in source order until the graph is stored (`Ok`) or the
    /// step must end.
    ///
    /// The step reads and unlinks first ([`Self::read`]), plans the rows of
    /// the nodes it read in parallel ([`Self::plan`]), and then admits the
    /// plans in source order, so the cursor, the position and the counters
    /// cover exactly the rows whose plans the step's transaction holds.
    async fn store(
        &mut self,
        rows: Option<LabelSource<'_, DbTransaction>>,
    ) -> std::result::Result<(), Halt> {
        let step = self.step;
        let kind = step.definition.element_kind();
        self.restage_journal()?;
        let read = self.read(rows).await?;
        self.reached = self.reached.max(read.position);
        let mut plans = self.plan(&read)?.into_iter();
        self.restage_journal()?;
        // Imperative: every admitted row moves the limits the next meets.
        for row in read.rows {
            let cursor = IndexCursor::try_new(row.key.clone()).map_err(operation_error)?;
            let Some((_, entity_id, document)) = row.node else {
                self.accounting
                    .admit(row.input_bytes, self.accounting.vector_writes, 0, 0, 0)?;
                self.position = row.position;
                self.cursor = Some(cursor);
                continue;
            };
            let plan = plans.next().ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "bulk vector write step planned fewer nodes than it read".to_string(),
                )
            })?;
            let planned = plan.measurement();
            let lifecycle = lifecycle_write_measurement(
                &self.target,
                kind,
                entity_id,
                AppliedStateTransition::Put(document.partition()),
                None,
                &[],
            )?;
            let cumulative = self.cumulative(planned)?;
            let bytes = self
                .admit(plan, cumulative, lifecycle, entity_id)
                .map_err(|halt| Self::for_row(halt, row.key, entity_id))?;
            self.nodes = recording::WriteMeasurement::from_exact_parts(
                self.nodes.operations().saturating_add(planned.operations()),
                self.nodes
                    .encoded_bytes()
                    .saturating_add(planned.encoded_bytes()),
            );
            stage_applied(
                step.transaction,
                step.scope,
                step.operation,
                kind,
                entity_id,
                document.partition().clone(),
            )?;
            self.accounting
                .admit(row.input_bytes, cumulative, bytes, lifecycle.0, lifecycle.1)?;
            self.position = row.position;
            self.cursor = Some(cursor);
        }
        self.position = read.position;
        match read.end {
            ReadEnd::Limits => return Err(Halt::BatchFull),
            // Every row the source read is admitted, so the scan resumes
            // behind the last id it took, as the serial scan's does.
            ReadEnd::Paused(cursor) => {
                self.cursor = Some(cursor);
                return Err(Halt::BatchFull);
            }
            ReadEnd::Finished => {}
        }
        let checkpoint = self.write.checkpoint();
        self.index
            .stage_bulk_metadata(&self.write, self.graph, self.config.clone())
            .await?;
        let plan = self
            .write
            .plan_since(checkpoint)
            .map_err(measurement_error)?;
        let cumulative = self.cumulative(recording::WriteMeasurement::zero())?;
        let bytes = self.admit(plan, cumulative, (0, 0), IndexEntityId::initial())?;
        self.accounting.admit_vector_writes(cumulative, bytes);
        Ok(())
    }
}

/// What a pass-3 step came to.
pub(super) enum Written {
    /// The step's result, to commit.
    Step(Box<VectorStepResult>),
    /// The step staged nothing and the build must block.
    Blocked(Blocking),
}

/// Pass 3: stages the next nodes of `graph` in source order and the scan
/// progress that covers them.
///
/// Blockers follow [`super::scan::scan_source`]: a row that cannot be admitted
/// blocks only a step that staged nothing, which the step reports instead of
/// a result ([`Written::Blocked`]): the build leaves the bulk stage before it
/// blocks.
///
/// Every step but the last stores the bulk stage with the attempt's count.
/// The last stages the metadata row and leaves the bulk path for validation,
/// in one commit: the first stored stage an older binary can read again.
///
/// [`super::scan::scan_source`]: super::super::scan::scan_source
async fn write_step<D: Distance>(
    step: &ScanStep<'_>,
    graph: &mut BulkGraph<D>,
    writing: &mut Writing,
) -> std::result::Result<Written, StepFailure> {
    let Writing {
        journal,
        committed,
        position,
        step_input_bytes,
        unlink,
        unlinks,
        ..
    } = writing;
    let progress = &committed.scan;
    let physical_index_id = step.bulk_namespace()?;
    let target = VectorPlanTarget::build(step.scope, step.operation, step.record)?;
    let handle = target.physical::<D>(physical_index_id)?;
    // Source rows are read untracked and vector rows are staged here before
    // the step's transaction admits them, as in the serial scan.
    let planning = step.db.begin(IsolationLevel::Snapshot)?;
    // A step drops whatever its source fetched ahead of the rows it admits,
    // so a scan fetches about what the last step admitted, in more ranges at
    // a time once the configured ones no longer cover that.
    let configured = step.scan_tuning;
    let expected = usize::try_from(*step_input_bytes).unwrap_or(usize::MAX);
    let tasks = expected
        .div_ceil(configured.read_ahead_bytes().get())
        .clamp(
            configured.max_fetch_tasks().get(),
            configured.max_fetch_tasks().get().max(SOURCE_FETCH_TASKS),
        );
    let read_ahead = configured.read_ahead_bytes().get().max(expected / tasks);
    let rows = LabelSource::open(
        &planning,
        step.scope,
        step.definition.element_kind(),
        step.definition.label().as_str(),
        progress,
        step.limits,
        IndexLifecycleScanTuning::try_new(read_ahead, tasks)
            .map_err(|error| HelixDbError::InvariantViolation(error.to_string()))?,
    )
    .await?;
    let recorder = VectorWriteRecorder::new();
    let mut batch = WriteBatch {
        step,
        index: VectorIndex::<D>::from_generation(&handle, Arc::clone(step.simhasher_registry))
            .with_batch_reads(step.batch_reads),
        config: VectorIndexConfig::from_v2_definition(step.definition, handle.physical_name()),
        target,
        planning: &planning,
        write: recorder.bind(&planning),
        nodes: recording::WriteMeasurement::zero(),
        graph,
        journal,
        accounting: VectorBatchAccounting::new(progress.counters, step.limits),
        cursor: progress.cursor.clone(),
        position: *position,
        journal_applied: 0,
        unlinked: 0,
        unlink_time: Duration::ZERO,
        unlink_step_time: unlink.step_time,
        reached: *position,
    };
    let halted = batch.store(rows).await;
    let WriteBatch {
        accounting,
        cursor,
        position,
        journal_applied,
        unlinked,
        unlink_time,
        reached,
        ..
    } = batch;
    // The unlinks are made in the graph whatever becomes of the step.
    *unlinks = Unlinks {
        nodes: unlinks.nodes.saturating_add(unlinked as u32),
        passed: unlinks.passed.max(reached),
        time: unlinks.time + unlink_time,
    };
    let stored = match halted {
        Ok(()) => true,
        Err(Halt::BatchFull) => false,
        Err(Halt::Blocked(blocking)) => return Ok(Written::Blocked(blocking)),
        Err(Halt::Failed(error)) => return Err(StepFailure::Intact(error)),
        Err(Halt::Torn(error)) => return Err(StepFailure::Torn(error)),
    };
    // A hint only, so it follows the step whether or not its commit lands.
    *step_input_bytes = accounting.input_bytes;
    let planned_writes = accounting.vector_writes.operations();
    // The counters are this pass's alone, as a serial scan of the same rows
    // counts them: pass 1 stored nothing of what it read.
    let (counters, single_vector_output_bytes) = accounting.finish_with_max()?;
    let (stage, next) = if stored {
        (source_row::scan_finished(counters), None)
    } else {
        let next = BulkBuildProgress {
            scan: SourceScanProgress {
                inclusive_upper_bound: progress.inclusive_upper_bound.clone(),
                cursor,
                counters,
            },
            attempts: committed.attempts,
        };
        (
            VectorBuildStage::BulkBuild(next.clone()),
            Some((next, position)),
        )
    };
    Ok(Written::Step(Box::new(VectorStepResult {
        result: progressed_build(stage),
        single_vector_output_bytes,
        physical_operations: 0,
        output_bytes: 0,
        vector_planning: VectorPlanningUsage {
            planned_writes,
            ..VectorPlanningUsage::default()
        },
        counters: StepCounters::Continued,
        committed: Some(CommittedStepState::VectorBulkBuild(
            BulkBuildCommit::Stored {
                next,
                journal_applied,
            },
        )),
    })))
}

#[cfg(test)]
#[path = "write_tests.rs"]
mod tests;
