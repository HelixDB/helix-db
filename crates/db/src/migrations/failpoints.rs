//! Test-only crash-injection boundaries and checkpoints for migration recovery
//! tests. Each is armed in-process and fires at most once.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use slatedb::DbReadOps;

use crate::error::{HelixDbError, Result};

/// Crash-injection boundaries armed in-process by [`inject_migration_failpoint_once`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MigrationFailpoint {
    JobCreationBeforeCommit,
    JobCreationAfterCommit,
    AllocatorReservationBefore,
    AllocatorReservationAfter,
    BatchReadBefore,
    BatchReadAfter,
    BatchWriteBefore,
    BatchWriteAfter,
    BatchCommitBefore,
    BatchCommitAfter,
    StageTransitionBefore,
    StageTransitionAfter,
    RewriteCompletionBefore,
    RewriteCompletionAfter,
    CleanupEnqueueBefore,
    CleanupEnqueueAfter,
    CleanupDeleteBefore,
    CleanupDeleteAfter,
    LegacyVectorReservationBefore,
    LegacyVectorReservationAfter,
    LegacyDefinitionEnqueueBefore,
    LegacyDefinitionEnqueueAfter,
    LegacyVectorValidationCheckpointBefore,
    LegacyVectorValidationCheckpointAfter,
    LegacyVectorMetadataPublicationBefore,
    LegacyVectorMetadataPublicationAfter,
    LegacyVectorReservationTransitionBefore,
    LegacyVectorReservationTransitionAfter,
    LegacyDefinitionRetirementBefore,
    LegacyDefinitionRetirementAfter,
    MigrationReadyPublicationBefore,
    MigrationReadyPublicationAfter,
    StorageSchemaCompletionBefore,
    StorageSchemaCompletionAfter,
    VectorDirectoryPreflightCommitBefore,
    VectorDirectoryPreflightCommitAfter,
    VectorDirectoryBackfillCommitBefore,
    VectorDirectoryBackfillCommitAfter,
    VectorDirectoryVerificationCommitBefore,
    VectorDirectoryVerificationCommitAfter,
    VectorDirectoryPublicationCommitBefore,
    VectorDirectoryPublicationCommitAfter,
}

/// Durable legacy-text rebuild boundary selected by migration acceptance tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LegacyTextMigrationCheckpoint {
    BeforeEnqueue,
    SourceScan,
    ValidatePages,
    ValidateRoots,
    ValidateEntityStates,
    AfterActivationBeforeRetirement,
}

#[derive(Debug, Default)]
struct LegacyTextMigrationCheckpointState {
    target: Option<LegacyTextMigrationCheckpoint>,
    triggered: bool,
}

static LEGACY_TEXT_MIGRATION_CHECKPOINT: Mutex<LegacyTextMigrationCheckpointState> =
    Mutex::new(LegacyTextMigrationCheckpointState {
        target: None,
        triggered: false,
    });

/// Arms one non-persisted, process-local migration interruption.
pub(crate) fn inject_legacy_text_migration_checkpoint_once(
    checkpoint: LegacyTextMigrationCheckpoint,
) -> Result<()> {
    let mut state = LEGACY_TEXT_MIGRATION_CHECKPOINT
        .lock()
        .expect("legacy text migration checkpoint mutex is healthy");
    if state.target.is_some() {
        return Err(HelixDbError::Config(
            "a legacy text migration checkpoint is already armed".to_string(),
        ));
    }
    state.target = Some(checkpoint);
    state.triggered = false;
    Ok(())
}

/// Clears the test-only migration interruption before recovery reopen.
pub(crate) fn clear_legacy_text_migration_checkpoint() {
    *LEGACY_TEXT_MIGRATION_CHECKPOINT
        .lock()
        .expect("legacy text migration checkpoint mutex is healthy") =
        LegacyTextMigrationCheckpointState::default();
}

/// Reports whether the selected durable migration boundary was observed.
pub(crate) fn legacy_text_migration_checkpoint_was_triggered() -> bool {
    LEGACY_TEXT_MIGRATION_CHECKPOINT
        .lock()
        .expect("legacy text migration checkpoint mutex is healthy")
        .triggered
}

pub(super) fn trip_legacy_text_migration_checkpoint(
    checkpoint: LegacyTextMigrationCheckpoint,
) -> Result<()> {
    let mut state = LEGACY_TEXT_MIGRATION_CHECKPOINT
        .lock()
        .expect("legacy text migration checkpoint mutex is healthy");
    if state.target == Some(checkpoint) {
        state.triggered = true;
    }
    if state.triggered {
        return Err(HelixDbError::MigrationRequired {
            reason: format!(
                "injected legacy text migration interruption at {:?}",
                state
                    .target
                    .expect("triggered checkpoint retains its target")
            ),
        });
    }
    Ok(())
}

pub(super) fn check_legacy_text_migration_interruption() -> Result<()> {
    let state = LEGACY_TEXT_MIGRATION_CHECKPOINT
        .lock()
        .expect("legacy text migration checkpoint mutex is healthy");
    if state.triggered {
        return Err(HelixDbError::MigrationRequired {
            reason: format!(
                "injected legacy text migration interruption at {:?}",
                state
                    .target
                    .expect("triggered checkpoint retains its target")
            ),
        });
    }
    Ok(())
}

/// Observes an exact text-build stage before a worker runs a step from it:
/// once when the dispatcher observes the queued operation, and before every
/// step a worker runs under a retained claim.
pub(crate) fn observe_legacy_text_migration_operation(
    operation: &crate::index_lifecycle::IndexOperationRecord,
) -> Result<()> {
    use crate::index_lifecycle::{
        IndexOperationProgress, TextBuildProgress, TextBuildStage, TextManifestValidationProgress,
    };

    let IndexOperationProgress::TextBuild(TextBuildProgress::Constructing(stage)) =
        operation.progress()
    else {
        return check_legacy_text_migration_interruption();
    };
    let checkpoint = match stage {
        TextBuildStage::ScanSource(_) => Some(LegacyTextMigrationCheckpoint::SourceScan),
        TextBuildStage::ValidateManifests(validation) => Some(match validation {
            TextManifestValidationProgress::Pages(_) => {
                LegacyTextMigrationCheckpoint::ValidatePages
            }
            TextManifestValidationProgress::Roots(_) => {
                LegacyTextMigrationCheckpoint::ValidateRoots
            }
            TextManifestValidationProgress::EntityStates(_) => {
                LegacyTextMigrationCheckpoint::ValidateEntityStates
            }
        }),
        // Queued builds never persist CatchUp; pre-queue records holding it
        // block before any migration boundary.
        TextBuildStage::ScanPartitions(_)
        | TextBuildStage::CatchUp(_)
        | TextBuildStage::Compact(_)
        | TextBuildStage::PrepareManifests(_)
        | TextBuildStage::Activate(_) => None,
    };
    match checkpoint {
        Some(checkpoint) => trip_legacy_text_migration_checkpoint(checkpoint),
        None => check_legacy_text_migration_interruption(),
    }
}

impl MigrationFailpoint {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::JobCreationBeforeCommit => "job_creation_before_commit",
            Self::JobCreationAfterCommit => "job_creation_after_commit",
            Self::AllocatorReservationBefore => "allocator_reservation_before",
            Self::AllocatorReservationAfter => "allocator_reservation_after",
            Self::BatchReadBefore => "batch_read_before",
            Self::BatchReadAfter => "batch_read_after",
            Self::BatchWriteBefore => "batch_write_before",
            Self::BatchWriteAfter => "batch_write_after",
            Self::BatchCommitBefore => "batch_commit_before",
            Self::BatchCommitAfter => "batch_commit_after",
            Self::StageTransitionBefore => "stage_transition_before",
            Self::StageTransitionAfter => "stage_transition_after",
            Self::RewriteCompletionBefore => "rewrite_completion_before",
            Self::RewriteCompletionAfter => "rewrite_completion_after",
            Self::CleanupEnqueueBefore => "cleanup_enqueue_before",
            Self::CleanupEnqueueAfter => "cleanup_enqueue_after",
            Self::CleanupDeleteBefore => "cleanup_delete_before",
            Self::CleanupDeleteAfter => "cleanup_delete_after",
            Self::LegacyVectorReservationBefore => "legacy_vector_reservation_before",
            Self::LegacyVectorReservationAfter => "legacy_vector_reservation_after",
            Self::LegacyDefinitionEnqueueBefore => "legacy_definition_enqueue_before",
            Self::LegacyDefinitionEnqueueAfter => "legacy_definition_enqueue_after",
            Self::LegacyVectorValidationCheckpointBefore => {
                "legacy_vector_validation_checkpoint_before"
            }
            Self::LegacyVectorValidationCheckpointAfter => {
                "legacy_vector_validation_checkpoint_after"
            }
            Self::LegacyVectorMetadataPublicationBefore => {
                "legacy_vector_metadata_publication_before"
            }
            Self::LegacyVectorMetadataPublicationAfter => {
                "legacy_vector_metadata_publication_after"
            }
            Self::LegacyVectorReservationTransitionBefore => {
                "legacy_vector_reservation_transition_before"
            }
            Self::LegacyVectorReservationTransitionAfter => {
                "legacy_vector_reservation_transition_after"
            }
            Self::LegacyDefinitionRetirementBefore => "legacy_definition_retirement_before",
            Self::LegacyDefinitionRetirementAfter => "legacy_definition_retirement_after",
            Self::MigrationReadyPublicationBefore => "migration_ready_publication_before",
            Self::MigrationReadyPublicationAfter => "migration_ready_publication_after",
            Self::StorageSchemaCompletionBefore => "storage_schema_completion_before",
            Self::StorageSchemaCompletionAfter => "storage_schema_completion_after",
            Self::VectorDirectoryPreflightCommitBefore => {
                "vector_directory_preflight_commit_before"
            }
            Self::VectorDirectoryPreflightCommitAfter => "vector_directory_preflight_commit_after",
            Self::VectorDirectoryBackfillCommitBefore => "vector_directory_backfill_commit_before",
            Self::VectorDirectoryBackfillCommitAfter => "vector_directory_backfill_commit_after",
            Self::VectorDirectoryVerificationCommitBefore => {
                "vector_directory_verification_commit_before"
            }
            Self::VectorDirectoryVerificationCommitAfter => {
                "vector_directory_verification_commit_after"
            }
            Self::VectorDirectoryPublicationCommitBefore => {
                "vector_directory_publication_commit_before"
            }
            Self::VectorDirectoryPublicationCommitAfter => {
                "vector_directory_publication_commit_after"
            }
        }
    }
}

static INJECTED_MIGRATION_FAILPOINT: Mutex<Option<MigrationFailpoint>> = Mutex::new(None);
static MIGRATION_FAILPOINT_TRIGGERED: AtomicBool = AtomicBool::new(false);
/// One-based number of the legacy vector preflight to hold open; 0 holds none.
pub(super) static LEGACY_VECTOR_PREFLIGHT_HOLD: AtomicUsize = AtomicUsize::new(0);
pub(super) static LEGACY_VECTOR_PREFLIGHTS_BEGUN: AtomicUsize = AtomicUsize::new(0);
pub(super) const LEGACY_VECTOR_PREFLIGHT_HOLD_LIMIT: std::time::Duration =
    std::time::Duration::from_secs(2);

/// Overlaps legacy vector adoption activations with one preflight.
///
/// Counting from this call, the `preflight`-th legacy vector preflight stays
/// open after its reads until another commit changes a reservation, or for
/// at most two seconds. Every adoption activation waits, before it stages its
/// writes, until that preflight has begun. So when the index worker can
/// activate while that preflight runs, the activation commits inside the
/// preflight's read window and the preflight's commit conflicts.
pub(crate) fn hold_legacy_vector_preflight(preflight: std::num::NonZeroUsize) {
    LEGACY_VECTOR_PREFLIGHTS_BEGUN.store(0, Ordering::SeqCst);
    LEGACY_VECTOR_PREFLIGHT_HOLD.store(preflight.get(), Ordering::SeqCst);
}

/// Waits until the preflight [`hold_legacy_vector_preflight`] holds has begun.
pub(crate) async fn await_held_legacy_vector_preflight() {
    loop {
        let held = LEGACY_VECTOR_PREFLIGHT_HOLD.load(Ordering::SeqCst);
        if held == 0 || LEGACY_VECTOR_PREFLIGHTS_BEGUN.load(Ordering::SeqCst) >= held {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
}

pub(super) async fn reservation_rows_for_test(
    read: &(impl DbReadOps + Send + Sync),
    prefix: &Bytes,
) -> Result<Vec<(Bytes, Bytes)>> {
    let mut rows = read.scan_prefix(prefix.clone(), ..).await?;
    let mut collected = Vec::new();
    while let Some(row) = rows.next().await? {
        collected.push((row.key, row.value));
    }
    Ok(collected)
}

impl MigrationFailpoint {
    /// Driver checkpoints simulate a temporary interruption so cold reopen can
    /// retry the exact adoption claim. Real configuration errors stay permanent.
    fn injected_error(self) -> HelixDbError {
        let message = format!("injected migration failpoint {}", self.as_str());
        if matches!(
            self,
            Self::LegacyVectorValidationCheckpointBefore
                | Self::LegacyVectorValidationCheckpointAfter
                | Self::LegacyVectorMetadataPublicationBefore
                | Self::LegacyVectorMetadataPublicationAfter
                | Self::LegacyVectorReservationTransitionBefore
                | Self::LegacyVectorReservationTransitionAfter
                | Self::LegacyDefinitionRetirementBefore
                | Self::LegacyDefinitionRetirementAfter
        ) {
            HelixDbError::Storage(slatedb::Error::unavailable(message))
        } else {
            HelixDbError::Config(message)
        }
    }
}

/// Inject one typed migration error in this process for recovery verification.
pub(crate) fn inject_migration_failpoint_once(failpoint: MigrationFailpoint) -> Result<()> {
    let mut injected = INJECTED_MIGRATION_FAILPOINT.lock().map_err(|_| {
        HelixDbError::InvariantViolation("migration failpoint mutex was poisoned".to_string())
    })?;
    *injected = Some(failpoint);
    MIGRATION_FAILPOINT_TRIGGERED.store(false, Ordering::SeqCst);
    Ok(())
}

/// Return whether the currently requested one-shot failpoint fired.
pub(crate) fn migration_failpoint_was_triggered() -> bool {
    MIGRATION_FAILPOINT_TRIGGERED.load(Ordering::SeqCst)
}

pub(crate) fn trip_migration_failpoint(failpoint: MigrationFailpoint) -> Result<()> {
    let mut injected = INJECTED_MIGRATION_FAILPOINT.lock().map_err(|_| {
        HelixDbError::InvariantViolation("migration failpoint mutex was poisoned".to_string())
    })?;
    if *injected == Some(failpoint) {
        *injected = None;
        MIGRATION_FAILPOINT_TRIGGERED.store(true, Ordering::SeqCst);
        return Err(failpoint.injected_error());
    }
    Ok(())
}
