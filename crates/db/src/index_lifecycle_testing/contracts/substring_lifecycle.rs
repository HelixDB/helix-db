//! Substring generations through build, publication, compaction, restart
//! and drop, for nodes and edges, over one property and over every String
//! property.
//!
//! Each case seeds rows of every value shape, creates the index, lands one
//! write at every build stage, and finishes the build reopening the writer
//! after every committed step. Queued writes
//! then publish, more writes publish in many small epochs, the Active
//! compactor merges their splits, and the writer reopens once more. After
//! every phase the generation must hold exactly the documents its source
//! rows project (see [`super::super::substring_rows`]): no live entity is
//! missing, no retired one is live, and every document holds every gram of
//! its current text. The generation never holds a statistics row, and DROP
//! completes.

use std::sync::Arc;

use helix_grep::gram;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::ObjectStore;

use crate::encoding::property::property_value::PropertyValue;
use crate::encoding::property::Property;
use crate::encoding::v2::keys::scope::DataScope;
use crate::index_lifecycle::{
    IndexComponent, IndexDdlReceipt, IndexElementKind, IndexOperationStage, IndexOperationStatus,
    IndexStateV2, SubstringSource, ValidatedDynamicIndexDefinition,
    ValidatedSubstringIndexDefinition,
};
use crate::index_lifecycle_testing::{
    expected_substring_documents, substring_index_documents, LifecycleTestController,
    LifecycleTestScheduling,
};
use crate::HelixDB;

use super::{
    allocate_edge_ids, allocate_node_ids, contract_config, drive_to_terminal,
    drive_to_terminal_with_reopen, drive_until_stage, enqueue_search_mutation, put_edge_source,
    put_source, reopen_recovery_writer,
};

const LABEL: &str = "SubstringDoc";
const PROPERTY: &str = "body";
const SCOPE: DataScope = DataScope::LegacyUnscoped;
/// Rows seeded before the index exists.
const SEEDED: u64 = 12;
/// Rows inserted while and after the build runs.
const INSERTED: u64 = 4;
/// Small publication epochs that leave enough splits to compact.
const EPOCHS: u64 = 10;

/// Runs the substring lifecycle for node and edge indexes over one property
/// and over every String property.
pub(super) async fn run() {
    for element_kind in [IndexElementKind::Node, IndexElementKind::Edge] {
        for source in [
            SubstringSource::Property(
                IndexComponent::try_new("property", PROPERTY).expect("the property validates"),
            ),
            SubstringSource::AllStrings,
        ] {
            run_case(element_kind, source).await;
        }
    }
}

fn row(body: PropertyValue) -> Vec<Property> {
    vec![
        Property::string("$label", LABEL),
        Property::new(PROPERTY, body),
        Property::string("other", "not indexed by body"),
    ]
}

/// The seeded value of row `ordinal`: strings (empty and long among them)
/// and every value a substring index leaves unindexed.
fn seeded_value(ordinal: u64) -> Option<PropertyValue> {
    Some(match ordinal {
        0 => PropertyValue::String("trial NCT01234567 registered".to_string()),
        1 => PropertyValue::String(String::new()),
        2 => PropertyValue::String("Hazard Ratio 0.82 (95% CI)".to_string()),
        3 => PropertyValue::I64(7),
        4 => PropertyValue::DateTime(1_700_000_000_000),
        5 => PropertyValue::StringArray(vec!["not".to_string(), "indexed".to_string()]),
        6 => return None,
        7 => PropertyValue::String("ab".to_string()),
        8 => PropertyValue::String("ünïcödé KELVIN \u{212A} long s \u{17F}".to_string()),
        _ => PropertyValue::String(format!("document {ordinal} {}", "x".repeat(64))),
    })
}

async fn write(
    db: &HelixDB,
    element_kind: IndexElementKind,
    entity_id: u64,
    before: &[Property],
    after: &[Property],
) {
    enqueue_search_mutation(db, SCOPE, element_kind, entity_id, before, after)
        .await
        .expect("a substring write commits with its queued operation");
}

async fn assert_exact(
    db: &HelixDB,
    definition: &ValidatedSubstringIndexDefinition,
    ids: &[u64],
    phase: &str,
) -> u64 {
    let (actual, splits) = substring_index_documents(db, SCOPE, &definition.identity()).await;
    let expected = expected_substring_documents(db, SCOPE, definition, ids.iter().copied()).await;
    assert_eq!(
        actual.keys().collect::<Vec<_>>(),
        expected.keys().collect::<Vec<_>>(),
        "{phase}: indexed entities"
    );
    assert_eq!(actual, expected, "{phase}: indexed grams");
    splits
}

async fn run_case(element_kind: IndexElementKind, source: SubstringSource) {
    let all_strings = source == SubstringSource::AllStrings;
    let database = format!("index-lifecycle-substring-{element_kind:?}-{all_strings}");
    let object_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let config = contract_config();
    let mut db = HelixDB::open_with_object_store_for_index_lifecycle_testing(
        &database,
        Arc::clone(&object_store),
        config.clone(),
        LifecycleTestScheduling::Explicit,
    )
    .await
    .expect("substring writer opens");
    let controller = LifecycleTestController::new();
    let definition =
        ValidatedSubstringIndexDefinition::try_new(element_kind, LABEL, source, gram::Scheme::V1)
            .expect("the substring definition validates");
    let ids = match element_kind {
        IndexElementKind::Node => allocate_node_ids(&db, SEEDED + INSERTED).await,
        IndexElementKind::Edge => allocate_edge_ids(&db, SEEDED + INSERTED).await,
    }
    .collect::<Vec<_>>();
    let mut rows = std::collections::BTreeMap::new();
    for (ordinal, entity_id) in ids
        .iter()
        .copied()
        .take(usize::try_from(SEEDED).unwrap())
        .enumerate()
    {
        let properties = match seeded_value(u64::try_from(ordinal).unwrap()) {
            Some(value) => row(value),
            None => vec![Property::string("$label", LABEL)],
        };
        match element_kind {
            IndexElementKind::Node => put_source(&db, SCOPE, entity_id, &properties).await,
            IndexElementKind::Edge => put_edge_source(&db, SCOPE, entity_id, &properties).await,
        }
        rows.insert(entity_id, properties);
    }

    let IndexDdlReceipt::Accepted { operation_id, .. } = controller
        .create_index(
            &db,
            SCOPE,
            ValidatedDynamicIndexDefinition::Substring(definition.clone()),
            helix_planner::ir::IndexCreateMode::ErrorIfExists,
        )
        .await
        .expect("a substring CREATE is accepted")
    else {
        panic!("a fresh substring CREATE enqueues one build");
    };

    // One write lands at every build stage: each queues and publishes after
    // activation, and the partition scan reconciles what it reads again.
    let mut set = |entity_id: u64, after: Vec<Property>| {
        let before = rows.insert(entity_id, after.clone()).unwrap_or_default();
        (entity_id, before, after)
    };
    let late = [
        // Re-texted, String turned into a number, deleted, a number turned
        // into a String, and fresh inserts.
        (
            IndexOperationStage::Scan,
            set(
                ids[0],
                row(PropertyValue::String("trial NCT07654321 amended".into())),
            ),
        ),
        (
            IndexOperationStage::ScanPartitions,
            set(ids[2], row(PropertyValue::I64(5))),
        ),
        (IndexOperationStage::Compact, set(ids[9], Vec::new())),
        (
            IndexOperationStage::PrepareManifests,
            set(
                ids[3],
                row(PropertyValue::String("now indexed text".into())),
            ),
        ),
        (
            IndexOperationStage::ValidateManifests,
            set(
                ids[12],
                row(PropertyValue::String("inserted during build".into())),
            ),
        ),
        (
            IndexOperationStage::Activate,
            set(
                ids[13],
                row(PropertyValue::String("inserted at activation".into())),
            ),
        ),
    ];
    for (stage, (entity_id, before, after)) in &late {
        drive_until_stage(&db, &controller, SCOPE, operation_id, *stage).await;
        write(&db, element_kind, *entity_id, before, after).await;
    }

    // Every remaining build step commits before a cold reopen.
    assert!(matches!(
        drive_to_terminal_with_reopen(
            &mut db,
            &database,
            &object_store,
            &config,
            &controller,
            SCOPE,
            operation_id,
        )
        .await,
        IndexOperationStatus::Succeeded { .. }
    ));
    db.publish_index_queues_for_lifecycle_testing()
        .await
        .expect("queued build writes publish");
    assert_exact(&db, &definition, &ids, "build writes published").await;

    // Small epochs after activation: each appends one split.
    for epoch in 0..EPOCHS {
        let entity_id = ids[usize::try_from(10 + epoch % 6).unwrap()];
        let after = match epoch % 4 {
            3 => row(PropertyValue::Bool(true)),
            _ => row(PropertyValue::String(format!(
                "epoch {epoch} revision text"
            ))),
        };
        let (entity_id, before, after) = set(entity_id, after);
        write(&db, element_kind, entity_id, &before, &after).await;
        db.publish_index_queues_for_lifecycle_testing()
            .await
            .expect("an epoch publishes");
    }
    // Text over the per-document limit fails the write and queues nothing.
    let limit = usize::try_from(crate::index_lifecycle::text::substring::MAX_VALUE_BYTES)
        .expect("the document limit fits usize");
    let pending = db.index_operation_queue_stats().pending_operations;
    assert!(matches!(
        enqueue_search_mutation(
            &db,
            SCOPE,
            element_kind,
            ids[1],
            &row(PropertyValue::String(String::new())),
            &row(PropertyValue::String("x".repeat(limit + 1))),
        )
        .await,
        Err(
            crate::error::HelixDbError::ActiveTextMutationLimitExceeded {
                resource: crate::error::ActiveTextMutationResource::SubstringDocumentBytes,
                ..
            }
        )
    ));
    assert_eq!(db.index_operation_queue_stats().pending_operations, pending);

    // A routed write that leaves the projected text unchanged (one number
    // replacing another) queues nothing.
    let pending = db.index_operation_queue_stats().pending_operations;
    let (entity_id, before, after) = set(ids[2], row(PropertyValue::I64(6)));
    write(&db, element_kind, entity_id, &before, &after).await;
    assert_eq!(
        db.index_operation_queue_stats().pending_operations,
        pending,
        "an unchanged projection queues no substring operation"
    );
    // A String property other than the source changes, and one is added
    // after the build: only an all-strings document holds them.
    let mut other = row(PropertyValue::DateTime(1_700_000_000_000));
    other[2] = Property::string("other", "other now indexed");
    let added = vec![
        Property::string("$label", LABEL),
        Property::string("added", "added after the build"),
    ];
    // Seeded rows no later write touches: a DateTime body, and no body.
    for (entity_id, after) in [(ids[4], other), (ids[6], added)] {
        let pending = db.index_operation_queue_stats().pending_operations;
        let (entity_id, before, after) = set(entity_id, after);
        write(&db, element_kind, entity_id, &before, &after).await;
        assert_eq!(
            db.index_operation_queue_stats().pending_operations > pending,
            all_strings,
            "{after:?}: only an all-strings source queues another property"
        );
    }
    // Each indexed value is bounded, not their join: two values within the
    // limit together over it commit.
    let half = "h".repeat(limit / 2 + 1);
    let mut joined = row(PropertyValue::String(half.clone()));
    joined.push(Property::string("second", half));
    let (entity_id, before, after) = set(ids[5], joined);
    write(&db, element_kind, entity_id, &before, &after).await;
    db.publish_index_queues_for_lifecycle_testing()
        .await
        .expect("the other-property writes publish");
    let splits_before = assert_exact(&db, &definition, &ids, "epochs published").await;
    assert!(
        splits_before
            >= u64::try_from(crate::index_lifecycle::text::substring::MIN_COMPACTION_FAN_IN)
                .unwrap(),
        "{splits_before} splits leave nothing to compact"
    );

    // The Active compactor merges sub-target splits outside the
    // publication permit and keeps every live version.
    let writer = db.lifecycle_test_writer_db().expect("writer storage");
    let limits = crate::config::SearchIndexBackfillLimits::default().text_compaction();
    let mut turns = 0;
    let lanes = crate::index_lifecycle::text::active_compaction::CompactorLanes::default();
    loop {
        let mut worked = false;
        for lane in crate::index_lifecycle::text::active_compaction::CompactionLane::ALL {
            worked |= crate::index_lifecycle::text::active_compaction::compact_once(
                writer,
                &db.inner.index_scope_gates,
                db.object_store(),
                db.path(),
                limits,
                lane,
                &lanes,
            )
            .await
            .expect("substring compaction succeeds");
        }
        if !worked {
            break;
        }
        turns += 1;
        assert!(turns < 64, "compaction converges");
    }
    let splits_after = assert_exact(&db, &definition, &ids, "compacted").await;
    assert!(
        splits_after < splits_before,
        "compaction merged {splits_before} splits into {splits_after}"
    );

    reopen_recovery_writer(&mut db, &database, &object_store, &config).await;
    assert_exact(&db, &definition, &ids, "reopened").await;
    for kind in [
        crate::encoding::v2::keys::RecordKind::TextCorpusStatistics,
        crate::encoding::v2::keys::RecordKind::TextTermStatistics,
        crate::encoding::v2::keys::RecordKind::TextStatisticsEntity,
        crate::encoding::v2::keys::RecordKind::AppliedState,
    ] {
        let record = crate::index_lifecycle::repository::load_index_record(
            db.lifecycle_test_writer_db().expect("writer storage"),
            SCOPE,
            &definition.identity(),
        )
        .await
        .unwrap()
        .unwrap();
        let prefix = crate::encoding::v2::keys::ManagedIndexKey::data_prefix(
            SCOPE,
            crate::encoding::v2::keys::ScopedKey::generation_prefix(
                kind,
                record.index_id(),
                record.state().generation(),
            ),
        );
        let mut scan = db
            .lifecycle_test_writer_db()
            .expect("writer storage")
            .scan_prefix(&prefix, ..)
            .await
            .unwrap();
        assert!(
            scan.next().await.unwrap().is_none(),
            "a substring generation holds no {kind:?} row"
        );
    }

    let IndexDdlReceipt::Accepted {
        operation_id: drop_operation_id,
        ..
    } = controller
        .drop_index(
            &db,
            SCOPE,
            &ValidatedDynamicIndexDefinition::Substring(definition.clone()),
        )
        .await
        .expect("an Active substring index accepts DROP")
    else {
        panic!("a first DROP enqueues cleanup");
    };
    assert!(matches!(
        drive_to_terminal(&db, &controller, SCOPE, drop_operation_id).await,
        IndexOperationStatus::Succeeded { .. }
    ));
    let dropped = crate::index_lifecycle::repository::load_index_record(
        db.lifecycle_test_writer_db().expect("writer storage"),
        SCOPE,
        &definition.identity(),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(dropped.state(), IndexStateV2::Dropped { .. }));
    // Writes after the drop queue nothing for the dropped generation.
    let (entity_id, before, after) = set(ids[0], row(PropertyValue::String("after drop".into())));
    write(&db, element_kind, entity_id, &before, &after).await;
    db.publish_index_queues_for_lifecycle_testing()
        .await
        .expect("nothing is left to publish");
    db.close().await.expect("substring writer closes");
}
