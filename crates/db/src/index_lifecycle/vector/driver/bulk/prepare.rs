//! Passes 1 and 2: the source read into memory and its graph linked, off
//! the lifecycle step.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;

use super::super::planner::deterministic_layer;
use super::super::source_row;
use super::memory::{build_bytes, MemoryReservation, Reserved, WriteAhead};
use super::parking::Turn;
use super::reports::PreparationProgress;
use super::source::{ReadCounts, Source, SourceRows, READ_RUN_RETRIES};
use crate::config::VectorBulkBuildTuning;
use crate::encoding::v2::values::property::view;
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::{BulkBuildProgress, IndexEntityId, VectorSerialBuildReason};
use crate::search::vector::{
    distance, BulkConstruction, BulkGraph, BulkParameters, BulkVectors, Distance,
};

/// Names the boxed linked graph of each distance kernel.
pub(super) struct BoxedBulkGraph;

impl distance::DistanceFamily for BoxedBulkGraph {
    type Of<D: Distance> = Box<BulkGraph<D>>;
}

/// A linked graph of whichever distance kernel its index is built for.
pub(super) type LinkedGraph = distance::AnyDistance<BoxedBulkGraph>;

impl LinkedGraph {
    /// Nodes the graph was linked with.
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Cosine(graph) => graph.len(),
            Self::Euclidean(graph) => graph.len(),
            Self::Manhattan(graph) => graph.len(),
        }
    }
}

/// An attempt whose count this process has committed and not yet seen
/// stored: it holds the attempt's turn and memory and has read nothing.
pub(super) struct Starting {
    /// The stage the attempt runs under, with its count.
    pub(super) attempt: BulkBuildProgress,
    pub(super) parameters: BulkParameters,
    pub(super) reserved: Reserved,
    pub(super) turn: Turn,
    /// The members the attempt reads, which its memory was reserved for.
    pub(super) source: Source,
    pub(super) progress: Arc<PreparationProgress>,
}

/// Passes 1 and 2 of one build, running off the lifecycle step.
pub(super) struct Preparation {
    pub(super) task: tokio::task::JoinHandle<()>,
    /// The passes' outcome, sent before the task wakes the operation.
    pub(super) done: tokio::sync::oneshot::Receiver<Result<Prepared>>,
    pub(super) cancelled: Arc<AtomicBool>,
    /// The stage stored while the passes run: nothing of the generation is.
    pub(super) attempt: BulkBuildProgress,
    pub(super) progress: Arc<PreparationProgress>,
}

impl Drop for Preparation {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Relaxed);
        self.task.abort();
    }
}

/// Outcome of passes 1 and 2.
pub(super) enum Prepared {
    /// The source cannot or need not be bulk built.
    Serial(VectorSerialBuildReason),
    /// The serial scan would block on the row of `entity_id` at `key`.
    Blocked {
        key: Bytes,
        entity_id: IndexEntityId,
    },
    /// The source holds no vector: there is no graph to link or to store.
    Empty { read: ReadCounts },
    /// Every source vector is linked.
    Linked {
        graph: LinkedGraph,
        reservation: MemoryReservation,
        write_ahead: WriteAhead,
    },
}

/// Passes 1 and 2: reads the row of every member `source` holds, run by
/// run, and links their vectors on a dedicated thread.
///
/// A row the serial scan would block on ends the attempt with
/// [`Prepared::Blocked`]. Nothing is stored while the passes run.
pub(super) async fn prepare<D: Distance>(
    source: Source,
    parameters: BulkParameters,
    tuning: VectorBulkBuildTuning,
    reserved: Reserved,
    turn: Turn,
    cancelled: Arc<AtomicBool>,
    progress: Arc<PreparationProgress>,
) -> Result<Prepared> {
    let started = Instant::now();
    let Reserved {
        mut reservation,
        bytes_per_vector,
        write_ahead,
        write_bytes,
    } = reserved;
    let dimension = source.definition.dimension() as usize;
    let mut vectors = BulkVectors::<D>::new(dimension);
    let mut scratch = view::Scratch::new();
    let members = source.members.len();
    let mut rows = SourceRows::new(
        &source,
        source.members.clone(),
        source.read_run.ids,
        u64::MAX,
        READ_RUN_RETRIES,
    );
    let mut counts = ReadCounts::default();
    // Imperative: any row can end the pass.
    loop {
        let Some(row) = rows.next().await? else {
            break;
        };
        let input_bytes = source_row::input_bytes(&row.key, &row.value);
        counts.entities += 1;
        counts.input_bytes = counts.input_bytes.saturating_add(input_bytes);
        progress
            .members_read
            .store(counts.entities, Ordering::Relaxed);
        // The step that collects the outcome finds the blocker again
        // ([`source_blocker`]).
        let Ok(document) = source_row::document(
            &source.definition,
            source.max_input_bytes,
            row.entity_id,
            input_bytes,
            &row.value,
            &mut scratch,
        ) else {
            return Ok(Prepared::Blocked {
                key: row.key,
                entity_id: row.entity_id,
            });
        };
        let Some(document) = document else {
            continue;
        };
        vectors.push(
            row.entity_id.get(),
            document.vector(),
            deterministic_layer(
                source.index_id,
                source.generation,
                &source.definition,
                row.entity_id,
                &document,
            ),
        );
    }
    drop(rows);
    let operation_id = source.operation_id;
    let hold_linking = source.seam.holds_bulk_linking();
    drop(source);
    // Only a source too large to count before it was read gets here with
    // fewer vectors than a bulk build is started for.
    let count = vectors.len();
    if count == 0 {
        return Ok(Prepared::Empty { read: counts });
    }
    if (count as u64) < tuning.min_vectors() {
        return Ok(Prepared::Serial(VectorSerialBuildReason::TooFewVectors));
    }
    reservation.shrink_to(build_bytes(bytes_per_vector, count as u64, write_bytes));
    tracing::info!(
        operation_id = %operation_id.as_uuid(),
        vectors = count,
        source_rows = counts.entities,
        label_members = members,
        reserved_bytes = reservation.bytes,
        elapsed_ms = started.elapsed().as_millis() as u64,
        "bulk vector build read its source"
    );
    // The reservation covers a vector for every member, so the vectors fit.
    progress
        .vectors
        .set(count as u64)
        .expect("the read pass ends once");
    let linking = Instant::now();
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let linked = Arc::clone(&progress);
    std::thread::Builder::new()
        .name("vector-bulk-build".to_string())
        .spawn(move || {
            // Held only by a test, so it can act while pass 2 is running.
            while hold_linking && !cancelled.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(1));
            }
            let constructed = BulkGraph::construct(
                vectors,
                parameters,
                tuning.construction_threads(),
                &cancelled,
                &linked.vectors_linked,
            )
            .map(|construction| (construction, reservation));
            // Nobody receives once the build was dropped.
            let _ = sender.send(constructed);
            drop(turn);
        })
        .map_err(|error| {
            HelixDbError::InvariantViolation(format!(
                "bulk vector construction thread did not start: {error}"
            ))
        })?;
    let (construction, reservation) = receiver.await.map_err(|_| {
        HelixDbError::InvariantViolation(
            "bulk vector construction thread stopped without a graph".to_string(),
        )
    })??;
    match construction {
        BulkConstruction::Built(graph) => {
            tracing::info!(
                operation_id = %operation_id.as_uuid(),
                vectors = count,
                threads = tuning.construction_threads().get(),
                elapsed_ms = linking.elapsed().as_millis() as u64,
                "bulk vector build linked its graph"
            );
            Ok(Prepared::Linked {
                graph: LinkedGraph::new::<D>(graph),
                reservation,
                write_ahead,
            })
        }
        // Only a dropped build raises the flag, and it awaits nothing.
        BulkConstruction::Cancelled => Err(HelixDbError::InvariantViolation(
            "bulk vector construction was cancelled while its build waited".to_string(),
        )),
    }
}
