use std::sync::Arc;

use slatedb::object_store::memory::InMemory;
use slatedb::{Db, IsolationLevel};

use super::*;
use crate::index_lifecycle::text::test_support;
use crate::index_lifecycle::{IndexElementKind, IndexEntityId};

fn initial_progress() -> TextCleanupProgress {
    TextCleanupProgress::DeleteMetadata(PrefixScanProgress {
        cursor: None,
        counters: OperationCounters::default(),
    })
}

#[tokio::test]
async fn cleanup_walks_typed_lanes_and_preserves_build_drop_terminal_shapes() {
    // A store that admits no dropped-generation entries: every cleanup
    // deletes its rows itself.
    let db = Db::open("text-cleanup-contracts", Arc::new(InMemory::new()))
        .await
        .expect("text cleanup test database opens");
    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .expect("text cleanup test database bootstraps V2 metadata");
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let operation = test_support::operation();
    let scope = DataScope::LegacyUnscoped;
    let limits = test_support::batch_limits(u64::MAX, u64::MAX, u64::MAX);

    let empty = step_cleanup(
        &transaction,
        scope,
        &operation,
        &initial_progress(),
        false,
        limits,
    )
    .await
    .unwrap();
    let IndexOperationStepResult::Progressed(IndexOperationProgress::TextCleanup(
        TextCleanupProgress::Finalize(final_progress),
    )) = empty
    else {
        panic!("empty metadata lanes advance to drop finalization")
    };
    assert_eq!(final_progress.counters, OperationCounters::default());
    assert!(matches!(
        step_cleanup(
            &transaction,
            scope,
            &operation,
            &TextCleanupProgress::Finalize(final_progress),
            false,
            limits,
        )
        .await
        .unwrap(),
        IndexOperationStepResult::Completed(IndexOperationOutcome::DropSucceeded)
    ));
    assert!(matches!(
        step_cleanup(
            &transaction,
            scope,
            &operation,
            &TextCleanupProgress::Finalize(NoCursorProgress {
                counters: OperationCounters::default(),
            }),
            true,
            limits,
        )
        .await
        .unwrap(),
        IndexOperationStepResult::Completed(IndexOperationOutcome::Build(
            BuildOperationOutcome::Aborted
        ))
    ));
    // A store that does not admit dropped-generation entries gets none.
    assert_eq!(dropped::load_entries(&transaction).await.unwrap(), vec![]);

    let artifact = test_support::artifact_row(
        scope,
        &operation,
        crate::index_lifecycle::work::TextPartition::Unpartitioned,
        0,
        1,
    );
    transaction
        .put(artifact.0.clone(), artifact.1.clone())
        .unwrap();
    assert!(matches!(
        step_cleanup(
            &transaction,
            scope,
            &operation,
            &initial_progress(),
            false,
            test_support::batch_limits(1, u64::MAX, u64::MAX),
        )
        .await
        .unwrap(),
        IndexOperationStepResult::Blocked(
            crate::index_lifecycle::IndexOperationBlocker::InvariantViolation
        )
    ));

    let deleted = step_cleanup(
        &transaction,
        scope,
        &operation,
        &initial_progress(),
        true,
        limits,
    )
    .await
    .unwrap();
    let IndexOperationStepResult::Progressed(IndexOperationProgress::TextBuild(
        TextBuildProgress::Aborting(TextCleanupProgress::DeleteMetadata(progress)),
    )) = deleted
    else {
        panic!("aborted build retains its exact cleanup cursor")
    };
    assert_eq!(progress.cursor.as_ref().unwrap().as_bytes(), &artifact.0);
    assert_eq!(progress.counters.entities, 1);
    assert!(transaction.get(&artifact.0).await.unwrap().is_none());
    assert!(matches!(
        step_cleanup(
            &transaction,
            scope,
            &operation,
            &TextCleanupProgress::DeleteMetadata(progress),
            true,
            limits,
        )
        .await
        .unwrap(),
        IndexOperationStepResult::Progressed(IndexOperationProgress::TextBuild(
            TextBuildProgress::Aborting(TextCleanupProgress::Finalize(_))
        ))
    ));
}

/// Proves a drop or an aborted build on an admitted store deletes no row
/// and ends by leaving its rows to compactions, which is what has the
/// commit store its entry; and that one an older image had begun row by
/// row, with a row counted or a cursor held, is handed over the same way
/// at its next step, deleting nothing more and keeping its counters.
#[tokio::test]
async fn an_admitted_cleanup_leaves_its_rows_to_compactions_whatever_it_had_deleted() {
    // The cleanup progress a step moved to, in the shape of its operation.
    fn progressed(result: IndexOperationStepResult, aborting: bool) -> TextCleanupProgress {
        match (result, aborting) {
            (
                IndexOperationStepResult::Progressed(IndexOperationProgress::TextCleanup(progress)),
                false,
            )
            | (
                IndexOperationStepResult::Progressed(IndexOperationProgress::TextBuild(
                    TextBuildProgress::Aborting(progress),
                )),
                true,
            ) => progress,
            (result, aborting) => {
                panic!("a cleanup step progresses in its own shape: {aborting} {result:?}")
            }
        }
    }
    let db = Db::open("text-cleanup-admitted", Arc::new(InMemory::new()))
        .await
        .expect("text cleanup test database opens");
    crate::migrations::startup::bootstrap_writer(&db)
        .await
        .expect("text cleanup test database bootstraps V2 metadata");
    dropped::admit_fixture(&db).await;
    let operation = test_support::operation();
    let scope = DataScope::LegacyUnscoped;
    let limits = test_support::batch_limits(u64::MAX, u64::MAX, u64::MAX);
    let partition = crate::index_lifecycle::work::TextPartition::Unpartitioned;
    let artifacts = [0, 1].map(|ordinal| {
        test_support::artifact_row(scope, &operation, partition.clone(), ordinal, 1)
    });
    let first = &artifacts[0].0;

    for aborting in [false, true] {
        for begun in [
            // Nothing deleted yet.
            PrefixScanProgress {
                cursor: None,
                counters: OperationCounters::default(),
            },
            // A row counted, by an image that deleted row by row.
            PrefixScanProgress {
                cursor: None,
                counters: OperationCounters {
                    entities: 1,
                    ..OperationCounters::default()
                },
            },
            // A cursor held, by the same.
            PrefixScanProgress {
                cursor: Some(IndexCursor::try_new(first.clone()).unwrap()),
                counters: OperationCounters::default(),
            },
        ] {
            let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
            for (key, value) in &artifacts {
                transaction.put(key.clone(), value.clone()).unwrap();
            }
            let TextCleanupProgress::Finalize(finalize) = progressed(
                step_cleanup(
                    &transaction,
                    scope,
                    &operation,
                    &TextCleanupProgress::DeleteMetadata(begun.clone()),
                    aborting,
                    limits,
                )
                .await
                .unwrap(),
                aborting,
            ) else {
                panic!("an admitted cleanup goes to its last step: {aborting} {begun:?}")
            };
            assert_eq!(finalize.counters, begun.counters, "{aborting} {begun:?}");
            let last = step_cleanup(
                &transaction,
                scope,
                &operation,
                &TextCleanupProgress::Finalize(finalize),
                aborting,
                limits,
            )
            .await
            .unwrap();
            assert!(
                matches!(
                    last,
                    IndexOperationStepResult::LeftToCompactions {
                        ends,
                        rows: DroppedGenerationRows::Text,
                    } if ends == CleanupEnd::of(aborting)
                ),
                "{aborting} {begun:?} {last:?}"
            );
            // Neither step wrote anything: every row is still there, and
            // the entry is the commit's to store, not the cleanup's.
            for (key, _) in &artifacts {
                assert!(transaction.get(key).await.unwrap().is_some());
            }
            assert_eq!(dropped::load_entries(&transaction).await.unwrap(), vec![]);
        }
    }
    db.close().await.expect("text cleanup test database closes");
}

#[test]
fn every_cleanup_lane_has_one_exact_owner_and_rejects_other_key_families() {
    let operation = test_support::operation();
    let index_id = operation.index_id();
    let generation = operation.generation();
    let partition = crate::index_lifecycle::work::TextPartition::Unpartitioned;
    let root = index_keys::TextManifestRootKey {
        index_id,
        generation,
        partition: partition.fingerprint(),
    };
    let entity = index_keys::IndexEntity {
        kind: IndexElementKind::Node,
        id: IndexEntityId::new(7),
    };
    let corpus = index_keys::TextCorpusStatisticsKey {
        index_id,
        generation,
        partition: partition.fingerprint(),
    };
    let keys = [
        (
            CleanupLane::BuildArtifact,
            index_keys::ScopedKey::TextBuildArtifact(index_keys::TextBuildArtifactKey {
                root,
                ordinal: 0,
            }),
        ),
        (
            CleanupLane::ManifestPage,
            index_keys::ScopedKey::TextManifestPage(index_keys::TextManifestPageKey {
                root,
                page: 0,
            }),
        ),
        (
            CleanupLane::ManifestRoot,
            index_keys::ScopedKey::TextManifestRoot(root),
        ),
        (
            CleanupLane::EntityState,
            index_keys::ScopedKey::TextEntityState(index_keys::TextEntityStateKey { root, entity }),
        ),
        (
            CleanupLane::CorpusStatistics,
            index_keys::ScopedKey::TextCorpusStatistics(corpus),
        ),
        (
            CleanupLane::TermStatistics,
            index_keys::ScopedKey::TextTermStatistics(index_keys::TextTermStatisticsKey {
                corpus,
                term: index_keys::TextTermFingerprint::new([1; 32]),
            }),
        ),
        (
            CleanupLane::StatisticsEntity,
            index_keys::ScopedKey::TextStatisticsEntity(index_keys::TextStatisticsEntityKey {
                index_id,
                generation,
                entity,
            }),
        ),
        (
            CleanupLane::BuildDelta,
            index_keys::ScopedKey::BuildDelta(index_keys::IndexEntityStateKey {
                index_id,
                generation,
                entity,
            }),
        ),
        (
            CleanupLane::AppliedState,
            index_keys::ScopedKey::AppliedState(index_keys::IndexEntityStateKey {
                index_id,
                generation,
                entity,
            }),
        ),
    ];
    for (expected, key) in keys {
        assert_eq!(key_owner(key).unwrap().0, expected);
    }
    assert!(key_owner(index_keys::ScopedKey::index_record(
        operation.identity().clone()
    ))
    .is_err());

    let artifact =
        test_support::artifact_row(DataScope::LegacyUnscoped, &operation, partition, 0, 1);
    let cursor = IndexCursor::try_new(artifact.0.clone()).unwrap();
    assert_eq!(
        cleanup_lane_from_cursor(DataScope::LegacyUnscoped, &operation, &cursor).unwrap(),
        CleanupLane::BuildArtifact
    );
    validate_owned_key(
        DataScope::LegacyUnscoped,
        &operation,
        CleanupLane::BuildArtifact,
        &artifact.0,
    )
    .unwrap();
    assert!(validate_owned_key(
        DataScope::LegacyUnscoped,
        &operation,
        CleanupLane::ManifestPage,
        &artifact.0,
    )
    .is_err());
}
