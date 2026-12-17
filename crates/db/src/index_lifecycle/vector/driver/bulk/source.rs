//! The source of a bulk build: its members, the runs pass 1 reads their
//! rows in, the scan tuning of a run, and the probe that sizes a build.

use std::time::Duration;

use bytes::Bytes;
use slatedb::{Db, IsolationLevel};

use super::super::source_row;
use super::ScanStep;
use crate::config::IndexLifecycleScanTuning;
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::values::property::view;
use crate::error::Result;
use crate::index_lifecycle::label_source::{self, LabelRead, LabelSource};
use crate::index_lifecycle::outbox;
use crate::index_lifecycle::vector::seam::VectorDriverSeam;
use crate::index_lifecycle::{
    IndexElementKind, IndexEntityId, IndexGenerationId, IndexId, IndexOperationBlocker,
    IndexOperationId, ValidatedVectorIndexDefinition,
};

/// Most bytes the fetches of one pass-1 scan hold in flight, across every
/// SST the scan merges; see [`read_tuning`].
pub(super) const READ_AHEAD_BYTES: usize = 256 << 20;

/// Most a pass-1 scan reads ahead per fetch.
const SOURCE_READ_AHEAD_BYTES: usize = 4 << 20;

/// Least a pass-1 scan reads ahead per fetch: SlateDB's own default for a
/// tuned lifecycle scan.
const SOURCE_MIN_READ_AHEAD_BYTES: usize = 256 << 10;

/// Most fetches a bulk build's source scan keeps in flight for one SST.
pub(super) const SOURCE_FETCH_TASKS: usize = 16;

/// Most label members pass 1 takes for one run of row reads. A run chooses
/// between one scan and point reads by how dense its own ids are.
pub(super) const READ_RUN_IDS: usize = 1 << 16;

/// Row bytes after which a pass-1 run ends and the next one starts.
pub(super) const READ_RUN_BYTES: u64 = 64 << 20;

/// Times a pass-1 run is read again after a failure the outbox would retry,
/// before the failure ends the attempt.
pub(super) const READ_RUN_RETRIES: u32 = 3;

/// Wait before the first retry of a pass-1 run: the retries of one run wait
/// three seconds together.
pub(super) const READ_RUN_RETRY_DELAY: Duration = Duration::from_millis(500);

/// Most rows one point read of pass 1 fetches, where a serial step reads
/// [`label_source::POINT_CHUNK_IDS`]: pass 1 has no step limit to overrun.
pub(super) const READ_POINT_IDS: usize = 256;

/// Label members whose rows a build reads, for each vector a bulk build is
/// started for, to learn whether its source holds that many.
pub(super) const PROBE_ROWS_PER_VECTOR: u64 = 8;

/// Source rows one attempt's pass 1 read, and the bytes it read them in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct ReadCounts {
    pub(super) entities: u64,
    pub(super) input_bytes: u64,
}

/// How much one run of a pass-1 read takes, and how it is read again.
#[derive(Debug, Clone, Copy)]
pub(super) struct ReadRun {
    /// Most label members the run takes.
    pub(super) ids: usize,
    /// Row bytes after which the run ends.
    pub(super) bytes: u64,
    /// How long a failed run waits before its first retry; the `n`th waits
    /// `n` times as long.
    pub(super) retry_delay: Duration,
}

/// The blocker of the source row pass 1 stopped at, read through the step's
/// transaction as the serial scan reads a row it blocks on, or `None` when
/// the row is gone or readable by now.
pub(super) async fn source_blocker(
    step: &ScanStep<'_>,
    key: &Bytes,
    entity_id: IndexEntityId,
) -> Result<Option<IndexOperationBlocker>> {
    let Some(value) = step.transaction.get(key).await? else {
        return Ok(None);
    };
    Ok(source_row::document(
        step.definition,
        step.limits.max_input_bytes().get(),
        entity_id,
        source_row::input_bytes(key, &value),
        &value,
        &mut view::Scratch::new(),
    )
    .err())
}

/// What passes 1 and 2 read, owned so they outlive the step that starts them.
///
/// It holds no snapshot and no transaction: while one is open SlateDB keeps
/// the write set of every later commit, memory no build reserves, and counts
/// those commits' merge operands against a quota past which writes fail. A
/// read of the whole source can take minutes, so each run of it opens a
/// snapshot of its own and drops it ([`Source::read`]).
pub(super) struct Source {
    pub(super) db: Db,
    pub(super) scope: DataScope,
    pub(super) kind: IndexElementKind,
    pub(super) operation_id: IndexOperationId,
    pub(super) index_id: IndexId,
    pub(super) generation: IndexGenerationId,
    pub(super) definition: ValidatedVectorIndexDefinition,
    /// The label's members up to the build's source bound, as of the
    /// snapshot they were taken in ([`ScanStep::source`]).
    pub(super) members: roaring::RoaringTreemap,
    pub(super) max_input_bytes: u64,
    pub(super) read_run: ReadRun,
    /// The seam of the driver whose build reads this source.
    pub(super) seam: VectorDriverSeam,
}

/// What one run of a pass-1 read came to.
struct Run {
    /// The present rows of the ids the run read, in ascending id order.
    rows: Vec<label_source::SourceRow>,
    /// The last id the run read or passed when it ended with ids left to
    /// read; `None` when it read every id it was given and none is left.
    passed: Option<u64>,
}

impl Source {
    /// Whether the source certainly holds fewer than `min_vectors` vectors:
    /// its rows ended before that many were found.
    ///
    /// Reads the rows of at most [`PROBE_ROWS_PER_VECTOR`] members for each
    /// of the vectors, so a small source is read whole and a large one is
    /// not, and no more than [`ReadRun::bytes`] of them in all, what one run
    /// of pass 1 reads: the probe runs on a lifecycle step, which holds the
    /// operation's claim and its lane, so it reads that much and one read
    /// more whatever the threshold is set to and however large the rows
    /// are. `false` also when those rows gave no answer, or one of them is a
    /// row the scan would block on, which the read pass reports.
    pub(super) async fn holds_fewer_vectors_than(&self, min_vectors: u64) -> Result<bool> {
        let probed = min_vectors.saturating_mul(PROBE_ROWS_PER_VECTOR);
        let whole = self.members.len() <= probed;
        // A run is read whole before its first row is looked at, so the
        // probe's runs take no more ids than the answer needs vectors. A run
        // that fails is not read again here, with a wait, but by the step
        // the outbox offers after it.
        let mut rows = SourceRows::new(
            self,
            self.members
                .iter()
                .take(usize::try_from(probed).unwrap_or(usize::MAX))
                .collect(),
            usize::try_from(min_vectors).unwrap_or(usize::MAX),
            self.read_run.bytes,
            0,
        );
        let mut scratch = view::Scratch::new();
        let mut vectors = 0_u64;
        // Imperative: the read ends at the first answer.
        loop {
            let Some(row) = rows.next().await? else {
                // The rows ended, or the bytes the probe may read did.
                return Ok(whole && rows.left.is_empty());
            };
            let Ok(document) = source_row::document(
                &self.definition,
                self.max_input_bytes,
                row.entity_id,
                source_row::input_bytes(&row.key, &row.value),
                &row.value,
                &mut scratch,
            ) else {
                return Ok(false);
            };
            vectors += u64::from(document.is_some());
            if vectors >= min_vectors {
                return Ok(false);
            }
        }
    }

    /// Scan tuning of the next pass-1 run, bounded by the SSTs the manifest
    /// holds now.
    fn read_tuning(&self) -> IndexLifecycleScanTuning {
        let manifest = self.db.manifest();
        read_tuning(
            manifest.l0().len()
                + manifest.compacted().len()
                + manifest
                    .segments()
                    .iter()
                    .map(|segment| segment.l0().len() + segment.compacted().len())
                    .sum::<usize>(),
        )
    }

    /// Reads the rows of `taken`, ascending ids of the source's members,
    /// under a snapshot opened here and dropped before this returns, as a
    /// step of the serial scan reads its own ([`LabelSource::over`]): by one
    /// scan where the ids are dense in their key range, and by point reads
    /// otherwise, until `bytes` are read. `more` says whether the source
    /// holds ids after them.
    ///
    /// Runs are therefore read at different moments. A row may be newer than
    /// the member set: its node is stored only if pass 3 still finds the
    /// vector this read (see "Source changes" in the module documentation).
    async fn read(&self, taken: Vec<u64>, more: bool, bytes: u64) -> Result<Run> {
        self.seam.before_bulk_read().await?;
        let snapshot = self.db.begin(IsolationLevel::Snapshot)?;
        let mut run = LabelSource::over(
            &snapshot,
            self.scope,
            self.kind,
            taken,
            more,
            label_source::ReadBounds {
                input_bytes: bytes,
                point_chunk_ids: std::num::NonZeroUsize::new(READ_POINT_IDS)
                    .expect("a point read fetches a row"),
            },
            self.read_tuning(),
        )
        .await?;
        let mut rows = Vec::new();
        // Imperative: the run ends where its source says.
        loop {
            match run.next().await? {
                LabelRead::Row(row) => rows.push(row),
                LabelRead::Exhausted => return Ok(Run { rows, passed: None }),
                LabelRead::Paused(cursor) => {
                    return Ok(Run {
                        rows,
                        passed: Some(label_source::cursor_id(
                            self.scope,
                            self.kind,
                            cursor.as_bytes(),
                        )?),
                    });
                }
            }
        }
    }
}

/// Scan tuning of a pass-1 scan that merges at most `ssts` SSTs: level-0
/// tables and sorted runs, of which a scan reads one table at a time.
///
/// SlateDB keeps up to the tuned number of fetches of the tuned size in
/// flight for each SST a scan merges, so a fixed tuning holds memory in
/// proportion to the shape of the LSM tree. This one divides
/// [`READ_AHEAD_BYTES`] among the SSTs: each gets up to
/// [`SOURCE_FETCH_TASKS`] fetches of up to [`SOURCE_READ_AHEAD_BYTES`], fewer
/// and smaller as there are more, and never less than one fetch of
/// [`SOURCE_MIN_READ_AHEAD_BYTES`]. The fetches of one scan therefore hold at
/// most [`READ_AHEAD_BYTES`] together, or that least fetch for each SST where
/// that is more (past a thousand SSTs).
pub(super) fn read_tuning(ssts: usize) -> IndexLifecycleScanTuning {
    let share = READ_AHEAD_BYTES / ssts.max(1);
    let read_ahead =
        (share / SOURCE_FETCH_TASKS).clamp(SOURCE_MIN_READ_AHEAD_BYTES, SOURCE_READ_AHEAD_BYTES);
    let tasks = (share / read_ahead).clamp(1, SOURCE_FETCH_TASKS);
    IndexLifecycleScanTuning::try_new(read_ahead, tasks).expect("neither bound is zero")
}

/// The present rows of some of a source's members, in ascending id order,
/// read in runs.
///
/// Each run takes up to `run_ids` of the ids left, at most
/// [`ReadRun::ids`], and reads their rows whole under a snapshot of its own
/// ([`Source::read`]); it ends once it has read [`ReadRun::bytes`], and the
/// next one starts behind the last id it read or passed. So no snapshot
/// outlives a run, and the rows of at most one run are held beside the
/// vectors already taken from the runs before it.
///
/// A run that fails with an error the outbox would retry (storage that is
/// unavailable for now) is read again in place, `retries` times at most,
/// [`ReadRun::retry_delay`] longer apart each time: the runs before it are
/// kept, and the failure reaches the caller only after the last retry. Pass
/// 1, a background task that would lose every run it has read, retries
/// [`READ_RUN_RETRIES`] times; the size probe, which runs on a lifecycle
/// step, never does.
pub(super) struct SourceRows<'a> {
    source: &'a Source,
    /// Ids no run has read or passed yet.
    pub(super) left: roaring::RoaringTreemap,
    /// Most ids a run takes.
    run_ids: usize,
    /// Row bytes the runs may still read together: the read ends, with ids
    /// left, once they are spent.
    bytes: u64,
    /// Times a failed run is read again in place.
    retries: u32,
    /// Rows of the last run not handed out yet.
    rows: std::vec::IntoIter<label_source::SourceRow>,
}

impl<'a> SourceRows<'a> {
    pub(super) fn new(
        source: &'a Source,
        ids: roaring::RoaringTreemap,
        run_ids: usize,
        bytes: u64,
        retries: u32,
    ) -> Self {
        Self {
            source,
            left: ids,
            run_ids: run_ids.clamp(1, source.read_run.ids.max(1)),
            bytes,
            retries,
            rows: Vec::new().into_iter(),
        }
    }

    /// The next present row, or `None` once every id is read or the bytes
    /// the runs may read are spent, which leaves ids in `left`.
    pub(super) async fn next(&mut self) -> Result<Option<label_source::SourceRow>> {
        // Imperative: a run that is used up starts the next, and a run may
        // hold no row.
        loop {
            let Some(row) = self.rows.next() else {
                if self.left.is_empty() || self.bytes == 0 {
                    return Ok(None);
                }
                self.rows = self.run().await?.into_iter();
                continue;
            };
            return Ok(Some(row));
        }
    }

    /// Reads the next run, again after a failure the outbox would retry,
    /// and takes its ids off the ids left.
    async fn run(&mut self) -> Result<Vec<label_source::SourceRow>> {
        let mut failures = 0_u32;
        // Imperative: a failed read is repeated with the same ids.
        loop {
            let taken = self.left.iter().take(self.run_ids).collect::<Vec<_>>();
            let more = self.left.len() > taken.len() as u64;
            let bytes = self.bytes.min(self.source.read_run.bytes);
            match self.source.read(taken, more, bytes).await {
                Ok(Run { rows, passed }) => {
                    match passed {
                        Some(passed) => {
                            self.left.remove_range(..=passed);
                        }
                        None => self.left.clear(),
                    }
                    let read = rows
                        .iter()
                        .map(|row| source_row::input_bytes(&row.key, &row.value))
                        .sum::<u64>();
                    self.bytes = self.bytes.saturating_sub(read);
                    return Ok(rows);
                }
                Err(error) => {
                    let retried = match outbox::DriverFailure::of(&error) {
                        outbox::DriverFailure::Retried(_) => failures < self.retries,
                        outbox::DriverFailure::Stops | outbox::DriverFailure::Blocks => false,
                    };
                    if !retried {
                        return Err(error);
                    }
                    failures += 1;
                    tracing::warn!(
                        operation_id = %self.source.operation_id.as_uuid(),
                        %error,
                        failures,
                        retries = self.retries,
                        "bulk vector build reads a run of its source again"
                    );
                    tokio::time::sleep(self.source.read_run.retry_delay * failures).await;
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "source_tests.rs"]
mod tests;
