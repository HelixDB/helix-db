use super::*;
use crate::index_lifecycle::VectorSerialBuildReason;

/// The remembered paths hold the latest path of the most recent operations.
#[test]
fn build_paths_remember_the_latest_operations() {
    let operations = (1..=REMEMBERED_BUILD_PATHS as u128 + 1)
        .map(|ordinal| {
            IndexOperationId::new(uuid::Uuid::from_u128(ordinal)).expect("operation id is non-nil")
        })
        .collect::<Vec<_>>();
    let reports = VectorBuildReports::default();
    let serial = VectorBuildPath::Serial(VectorSerialBuildReason::TooFewVectors);
    for operation_id in &operations[..REMEMBERED_BUILD_PATHS] {
        reports.record(*operation_id, serial);
    }
    assert_eq!(reports.path(operations[0]), Some(serial));
    assert_eq!(reports.path(operations[REMEMBERED_BUILD_PATHS]), None);

    // A new path for a remembered operation replaces the old one in place of
    // nothing else.
    reports.record(operations[0], VectorBuildPath::Bulk);
    assert_eq!(reports.path(operations[0]), Some(VectorBuildPath::Bulk));
    assert_eq!(reports.path(operations[1]), Some(serial));
    assert_eq!(reports.recent.lock().len(), REMEMBERED_BUILD_PATHS);

    // One more operation forgets the least recently recorded one.
    reports.record(operations[REMEMBERED_BUILD_PATHS], serial);
    assert_eq!(reports.path(operations[1]), None);
    assert_eq!(reports.path(operations[0]), Some(VectorBuildPath::Bulk));
    assert_eq!(
        reports.path(operations[REMEMBERED_BUILD_PATHS]),
        Some(serial)
    );
    assert_eq!(reports.recent.lock().len(), REMEMBERED_BUILD_PATHS);
}

/// What an attempt is doing is reported from its own counters, never past
/// their totals, until the process holds no attempt.
#[test]
fn an_attempts_phase_is_reported_from_its_counters() {
    let operation_id = IndexOperationId::from_bytes([0x31; 16]).unwrap();
    let reports = VectorBuildReports::default();
    assert_eq!(reports.phase(operation_id), None);
    reports.publish(
        operation_id,
        Some(Activity::Waiting(VectorBulkBuildWait::Turn)),
    );
    assert_eq!(
        reports.phase(operation_id),
        Some(VectorBulkBuildPhase::Waiting {
            waiting_for: VectorBulkBuildWait::Turn
        })
    );
    let progress = Arc::new(PreparationProgress {
        members: 10,
        ..PreparationProgress::default()
    });
    reports.publish(
        operation_id,
        Some(Activity::Preparing(Arc::clone(&progress))),
    );
    let reading = |members_read| {
        Some(VectorBulkBuildPhase::Reading {
            members_read,
            members: 10,
        })
    };
    assert_eq!(reports.phase(operation_id), reading(0));
    progress.members_read.store(7, Ordering::Relaxed);
    assert_eq!(reports.phase(operation_id), reading(7));
    progress.members_read.store(11, Ordering::Relaxed);
    assert_eq!(reports.phase(operation_id), reading(10));
    // The read ended with eight vectors: the attempt links them.
    progress.vectors.set(8).unwrap();
    let linking = |vectors_linked| {
        Some(VectorBulkBuildPhase::Linking {
            vectors_linked,
            vectors: 8,
        })
    };
    assert_eq!(reports.phase(operation_id), linking(0));
    progress.vectors_linked.store(5, Ordering::Relaxed);
    assert_eq!(reports.phase(operation_id), linking(5));
    progress.vectors_linked.store(9, Ordering::Relaxed);
    assert_eq!(reports.phase(operation_id), linking(8));
    reports.publish(
        operation_id,
        Some(Activity::Writing {
            nodes_written: 3,
            nodes: 8,
            paused_for_write_buffer: true,
        }),
    );
    assert_eq!(
        reports.phase(operation_id),
        Some(VectorBulkBuildPhase::Writing {
            nodes_written: 3,
            nodes: 8,
            paused_for_write_buffer: true,
        })
    );
    reports.publish(
        operation_id,
        Some(Activity::Discarding { rows_deleted: 40 }),
    );
    assert_eq!(
        reports.phase(operation_id),
        Some(VectorBulkBuildPhase::Discarding { rows_deleted: 40 })
    );
    reports.publish(operation_id, None);
    assert_eq!(reports.phase(operation_id), None);
}
