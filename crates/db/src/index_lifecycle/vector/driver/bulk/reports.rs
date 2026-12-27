//! What the bulk builds of this process report beside their stored
//! progress: the path each build took, and what its attempt is doing.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use crate::index_lifecycle::vector::seam::VectorDriverSeam;
use crate::index_lifecycle::{
    IndexOperationId, VectorBuildPath, VectorBulkBuildPhase, VectorBulkBuildWait,
};

/// Operations whose build path [`VectorBuildReports`] remembers.
const REMEMBERED_BUILD_PATHS: usize = 256;

/// What this process's bulk attempt of one operation is doing.
#[derive(Debug, Clone)]
pub(super) enum Activity {
    Waiting(VectorBulkBuildWait),
    /// Passes 1 and 2, which count as they go.
    Preparing(Arc<PreparationProgress>),
    Writing {
        nodes_written: u64,
        nodes: u64,
        paused_for_write_buffer: bool,
    },
    Discarding {
        rows_deleted: u64,
    },
}

/// Counts of one attempt's passes 1 and 2, which run off the lifecycle step.
#[derive(Debug, Default)]
pub(super) struct PreparationProgress {
    /// Label members the attempt reads.
    pub(super) members: u64,
    pub(super) members_read: AtomicU64,
    /// Vectors the read pass found, set once it ends and linking starts.
    pub(super) vectors: OnceLock<u64>,
    pub(super) vectors_linked: AtomicU64,
}

/// What the vector builds of this process report beside their stored
/// progress: the path each took, and what its bulk attempt is doing now.
///
/// Only that a build is on the bulk path is stored, with its stage and its
/// attempt count. Why a build scans serially, that a finished build was a
/// bulk one, and what a running attempt is doing is known to the process
/// that runs it: unknown after a restart until the operation's next scan
/// step, and to processes that only read.
#[derive(Debug, Default)]
pub(crate) struct VectorBuildReports {
    recent: parking_lot::Mutex<VecDeque<(IndexOperationId, VectorBuildPath)>>,
    active: parking_lot::Mutex<HashMap<IndexOperationId, Activity>>,
    /// Operations a scan step of this process found stored at the bulk
    /// stage, each with how many steps did: until a status read finds the
    /// applied and the durable record equal off that stage, the durable one
    /// may still be at it.
    bulk_stage: parking_lot::Mutex<VecDeque<(IndexOperationId, u64)>>,
    /// The seam of the driver whose builds these are.
    seam: VectorDriverSeam,
}

impl VectorBuildReports {
    /// Reports of the builds of the driver `seam` belongs to.
    pub(super) fn with_seam(seam: VectorDriverSeam) -> Self {
        Self {
            recent: parking_lot::Mutex::default(),
            active: parking_lot::Mutex::default(),
            bulk_stage: parking_lot::Mutex::default(),
            seam,
        }
    }

    /// Where a status read stops, if a test gates status reads, between its
    /// first look at the sightings and its read of the operation's records
    /// ([`VectorDriverSeam::before_status_records`]).
    pub(crate) async fn before_status_records(&self) {
        self.seam.before_status_records().await;
    }

    /// The seam of the driver whose builds these are.
    #[cfg(test)]
    pub(crate) fn seam(&self) -> &VectorDriverSeam {
        &self.seam
    }

    /// Path the latest scan of `operation_id` in this process took.
    pub(crate) fn path(&self, operation_id: IndexOperationId) -> Option<VectorBuildPath> {
        self.recent
            .lock()
            .iter()
            .find(|(recorded, _)| *recorded == operation_id)
            .map(|(_, path)| *path)
    }

    /// What this process's bulk attempt of `operation_id` is doing, or
    /// `None` when it runs none.
    pub(crate) fn phase(&self, operation_id: IndexOperationId) -> Option<VectorBulkBuildPhase> {
        let activity = self.active.lock().get(&operation_id).cloned()?;
        Some(match activity {
            Activity::Waiting(waiting_for) => VectorBulkBuildPhase::Waiting { waiting_for },
            Activity::Preparing(progress) => match progress.vectors.get() {
                None => VectorBulkBuildPhase::Reading {
                    members_read: progress
                        .members_read
                        .load(Ordering::Relaxed)
                        .min(progress.members),
                    members: progress.members,
                },
                Some(vectors) => VectorBulkBuildPhase::Linking {
                    vectors_linked: progress
                        .vectors_linked
                        .load(Ordering::Relaxed)
                        .min(*vectors),
                    vectors: *vectors,
                },
            },
            Activity::Writing {
                nodes_written,
                nodes,
                paused_for_write_buffer,
            } => VectorBulkBuildPhase::Writing {
                nodes_written,
                nodes,
                paused_for_write_buffer,
            },
            Activity::Discarding { rows_deleted } => {
                VectorBulkBuildPhase::Discarding { rows_deleted }
            }
        })
    }

    /// How many scan steps of this process found `operation_id` stored at
    /// the bulk stage, or `None` when none did since the durable record was
    /// last read off it: the applied record is then the one a restart finds,
    /// as far as the bulk stage goes.
    pub(crate) fn bulk_stage_sightings(&self, operation_id: IndexOperationId) -> Option<u64> {
        self.bulk_stage
            .lock()
            .iter()
            .find(|(seen, _)| *seen == operation_id)
            .map(|(_, sightings)| *sightings)
    }

    /// Forgets `operation_id` once a status read that began at `sightings`
    /// found its applied and durable records equal off the bulk stage: what
    /// a restart finds cannot return to that stage without another step of
    /// this process finding the operation there, which counts again.
    pub(crate) fn durably_left_bulk_stage(&self, operation_id: IndexOperationId, sightings: u64) {
        self.bulk_stage
            .lock()
            .retain(|seen| *seen != (operation_id, sightings));
    }

    /// Counts a scan step that found `operation_id` stored at the bulk
    /// stage.
    pub(super) fn found_at_bulk_stage(&self, operation_id: IndexOperationId) {
        let mut seen = self.bulk_stage.lock();
        let Some((_, sightings)) = seen.iter_mut().find(|(seen, _)| *seen == operation_id) else {
            if seen.len() == REMEMBERED_BUILD_PATHS {
                seen.pop_front();
            }
            seen.push_back((operation_id, 1));
            return;
        };
        *sightings += 1;
    }

    pub(super) fn record(&self, operation_id: IndexOperationId, path: VectorBuildPath) {
        let mut recent = self.recent.lock();
        recent.retain(|(recorded, _)| *recorded != operation_id);
        if recent.len() == REMEMBERED_BUILD_PATHS {
            recent.pop_front();
        }
        recent.push_back((operation_id, path));
    }

    /// Replaces what the attempt of `operation_id` is doing; `None` when the
    /// process runs none.
    pub(super) fn publish(&self, operation_id: IndexOperationId, activity: Option<Activity>) {
        let mut active = self.active.lock();
        match activity {
            Some(activity) => active.insert(operation_id, activity),
            None => active.remove(&operation_id),
        };
    }
}

#[cfg(test)]
#[path = "reports_tests.rs"]
mod tests;
