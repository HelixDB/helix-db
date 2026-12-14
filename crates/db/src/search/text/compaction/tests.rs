use std::num::NonZeroUsize;

use super::super::split::open_split_directory_from_file;
use super::*;
use crate::config::TextIndexDefinition;
use slatedb::object_store::memory::InMemory;
use slatedb::object_store::ObjectStoreExt;
use tantivy::directory::RamDirectory;
use tantivy::schema::{NumericOptions, Schema, TextOptions};

fn write_split_bundle(
    definition: &TextIndexDefinition,
    documents: &[super::super::TextDocumentInput],
    split_path: &Path,
) {
    let index_dir = tempfile::tempdir().expect("index tempdir");
    let (index, fields) =
        super::super::create_disk_index(index_dir.path(), definition).expect("create disk index");
    super::super::populate_index(&index, fields, documents).expect("populate index");
    let built = build_split_bundle(index_dir.path()).expect("build split bundle");
    fs::write(split_path, built.bytes).expect("write split bundle");
}

fn index_with_fast_field_contract(
    entity_fast: bool,
    logical_version_fast: bool,
    include_entity: bool,
    include_logical_version: bool,
) -> (Index, DocumentIdentityFields) {
    let mut schema_builder = Schema::builder();
    let mut entity_options = NumericOptions::default().set_indexed();
    if entity_fast {
        entity_options = entity_options.set_fast();
    }
    let mut logical_version_options = NumericOptions::default().set_indexed();
    if logical_version_fast {
        logical_version_options = logical_version_options.set_fast();
    }
    let entity_id =
        schema_builder.add_u64_field(super::super::ENTITY_ID_FIELD_NAME, entity_options);
    let logical_version = schema_builder.add_u64_field(
        super::super::LOGICAL_VERSION_FIELD_NAME,
        logical_version_options,
    );
    schema_builder.add_text_field("body", TextOptions::default());
    let index = Index::create_in_ram(schema_builder.build());
    let mut document = TantivyDocument::default();
    if include_entity {
        document.add_u64(entity_id, 1);
    }
    if include_logical_version {
        document.add_u64(logical_version, 1);
    }
    let mut writer = index.writer(15_000_000).unwrap();
    writer.add_document(document).unwrap();
    writer.commit().unwrap();
    drop(writer);
    (
        index,
        DocumentIdentityFields {
            entity_id,
            logical_version,
        },
    )
}

/// Inputs download several at once and still merge in full: every
/// input's document reaches the output, and one missing input fails the
/// preparation instead of merging the rest.
#[tokio::test]
async fn preparation_downloads_many_inputs_and_fails_on_a_missing_one() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let definition = TextIndexDefinition::new_node("Doc", "body").unwrap();
    let inputs = INPUT_DOWNLOAD_CONCURRENCY * 3 + 1;
    let mut splits = Vec::new();
    for entity_id in 1..=u64::try_from(inputs).unwrap() {
        splits.push(
            super::super::persist_documents_as_split(
                &store,
                "db",
                &definition,
                &[super::super::TextDocumentInput::new(
                    entity_id,
                    format!("document {entity_id}"),
                )],
            )
            .await
            .unwrap()
            .unwrap(),
        );
    }
    let limits = TextBackfillCompactionLimits::new(
        NonZeroUsize::new(inputs).unwrap(),
        NonZeroU64::new(64 * 1024 * 1024).unwrap(),
        NonZeroU64::new(128 * 1024 * 1024).unwrap(),
        NonZeroU64::new(64 * 1024 * 1024).unwrap(),
        NonZeroU64::new(1024 * 1024).unwrap(),
    );
    let schema = SplitSchema::Ranked(definition.analyzer());
    let prepared = prepare_text_build_compaction(
        &store,
        "db",
        schema,
        &splits,
        SplitPruning::Unavailable,
        limits,
    )
    .await
    .unwrap();
    let expected = (1..=u64::try_from(inputs).unwrap())
        .map(|entity_id| (entity_id, 1))
        .collect::<Vec<_>>();
    assert_eq!(prepared.document_versions(), expected.as_slice());
    let (payload, output, _) = prepared
        .finish(expected.iter().copied().collect())
        .await
        .unwrap()
        .unwrap()
        .into_parts();
    super::super::upload_blob(&store, "db", &payload)
        .await
        .unwrap();
    let inspect = tempfile::tempdir().unwrap();
    let split_path = inspect.path().join("output.split");
    materialize_split_ref_to_file(&store, "db", &output, &split_path)
        .await
        .unwrap();
    let output_dir = inspect.path().join("inspection");
    fs::create_dir_all(&output_dir).unwrap();
    assert_eq!(
        inspect_local_split_document_versions(&[split_path], &output_dir, schema).unwrap(),
        expected
    );

    store
        .delete(&super::super::blob_object_store_path(
            "db",
            splits[inputs / 2].blob.sha256,
        ))
        .await
        .unwrap();
    assert!(prepare_text_build_compaction(
        &store,
        "db",
        schema,
        &splits,
        SplitPruning::Unavailable,
        limits,
    )
    .await
    .is_err());
}

#[tokio::test]
async fn hidden_build_preparation_prunes_from_supplied_applied_versions() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let definition = TextIndexDefinition::new_node("Doc", "body").unwrap();
    let old = super::super::persist_documents_as_split(
        &store,
        "db",
        &definition,
        &[
            super::super::TextDocumentInput::new(1, "alice old").with_logical_version(1),
            super::super::TextDocumentInput::new(2, "deleted").with_logical_version(1),
        ],
    )
    .await
    .unwrap()
    .unwrap();
    let current = super::super::persist_documents_as_split(
        &store,
        "db",
        &definition,
        &[super::super::TextDocumentInput::new(1, "alice current").with_logical_version(2)],
    )
    .await
    .unwrap()
    .unwrap();
    let limits = TextBackfillCompactionLimits::new(
        NonZeroUsize::new(4).unwrap(),
        NonZeroU64::new(64 * 1024 * 1024).unwrap(),
        NonZeroU64::new(128 * 1024 * 1024).unwrap(),
        NonZeroU64::new(64 * 1024 * 1024).unwrap(),
        NonZeroU64::new(1024 * 1024).unwrap(),
    );
    let prepared = prepare_text_build_compaction(
        &store,
        "db",
        SplitSchema::Ranked(definition.analyzer()),
        &[old.clone(), current.clone()],
        SplitPruning::Unavailable,
        limits,
    )
    .await
    .unwrap();
    assert_eq!(prepared.document_versions(), &[(1, 1), (1, 2), (2, 1)]);
    assert!(prepared.input_bytes().get() > 0);
    let unpublished = prepared
        .finish(HashMap::from([(1, 2)]))
        .await
        .unwrap()
        .unwrap();
    let (payload, output, _) = unpublished.into_parts();
    assert!(store
        .head(&super::super::blob_object_store_path(
            "db",
            output.blob.sha256,
        ))
        .await
        .is_err());
    assert_eq!(
        super::super::upload_blob(&store, "db", &payload)
            .await
            .unwrap(),
        output.blob
    );
    let inspect = tempfile::tempdir().unwrap();
    let split_path = inspect.path().join("output.split");
    materialize_split_ref_to_file(&store, "db", &output, &split_path)
        .await
        .unwrap();
    let output_dir = inspect.path().join("inspection");
    fs::create_dir_all(&output_dir).unwrap();
    assert_eq!(
        inspect_local_split_document_versions(
            &[split_path],
            &output_dir,
            SplitSchema::Ranked(definition.analyzer()),
        )
        .unwrap(),
        vec![(1, 2)]
    );

    let stale = prepare_text_build_compaction(
        &store,
        "db",
        SplitSchema::Ranked(definition.analyzer()),
        &[old.clone(), current.clone()],
        SplitPruning::Unavailable,
        limits,
    )
    .await
    .unwrap();
    assert!(stale.finish(HashMap::new()).await.unwrap().is_none());

    let tiny_output_limits = TextBackfillCompactionLimits::new(
        limits.max_fan_in(),
        limits.max_input_bytes(),
        limits.max_temporary_disk_bytes(),
        NonZeroU64::MIN,
        limits.max_manifest_bytes(),
    );
    let oversized = prepare_text_build_compaction(
        &store,
        "db",
        SplitSchema::Ranked(definition.analyzer()),
        &[old, current],
        SplitPruning::Unavailable,
        tiny_output_limits,
    )
    .await
    .unwrap();
    assert!(matches!(
        oversized.finish(HashMap::from([(1, 2)])).await,
        Err(TextBuildCompactionError::OutputBlobExceeded { .. })
    ));
}

#[test]
fn stale_document_helpers_accept_empty_deletes_and_reject_invalid_overlays() {
    let definition = TextIndexDefinition::new_node("Doc", "body").unwrap();
    let (index, fields) = super::super::test_support::create_ram_index(&definition);
    let fields = DocumentIdentityFields {
        entity_id: fields.entity_id,
        logical_version: fields.logical_version,
    };

    assert!(collect_stale_documents(&index, fields, &HashMap::new())
        .unwrap()
        .is_empty());
    assert!(apply_stale_document_deletes(&index, fields, &[]).is_ok());

    let invalid_overlay = OverlayDirectory::union_of(vec![Box::new(RamDirectory::default())]);
    assert!(
        open_overlay_index(&invalid_overlay, SplitSchema::Ranked(definition.analyzer()))
            .unwrap_err()
            .to_string()
            .contains("failed to open text compaction index")
    );
}

#[test]
fn stale_document_collection_reports_fast_field_and_missing_value_invariants() {
    let (index, fields) = index_with_fast_field_contract(false, true, true, true);
    assert!(collect_stale_documents(&index, fields, &HashMap::new())
        .unwrap_err()
        .to_string()
        .contains("fast field 'entity_id' is unavailable"));

    let (index, fields) = index_with_fast_field_contract(true, false, true, true);
    assert!(collect_stale_documents(&index, fields, &HashMap::new())
        .unwrap_err()
        .to_string()
        .contains("fast field 'logical_version' is unavailable"));

    let (index, fields) = index_with_fast_field_contract(true, true, false, true);
    assert!(collect_stale_documents(&index, fields, &HashMap::new())
        .unwrap_err()
        .to_string()
        .contains("missing the entity_id field"));

    let (index, fields) = index_with_fast_field_contract(true, true, true, false);
    assert!(collect_stale_documents(&index, fields, &HashMap::new())
        .unwrap_err()
        .to_string()
        .contains("missing the logical_version field"));
}

#[test]
fn synthetic_meta_rejects_empty_invalid_duplicate_and_mismatched_inputs() {
    assert!(build_synthetic_meta_json(&[])
        .unwrap_err()
        .to_string()
        .contains("zero text splits"));
    let invalid: Vec<Box<dyn Directory>> = vec![Box::new(RamDirectory::default())];
    assert!(build_synthetic_meta_json(&invalid)
        .unwrap_err()
        .to_string()
        .contains("failed to open split"));

    let definition = TextIndexDefinition::new_node("Doc", "body").unwrap();
    let tempdir = tempfile::tempdir().unwrap();
    let split_path = tempdir.path().join("split.split");
    write_split_bundle(
        &definition,
        &[super::super::TextDocumentInput::new(1, "duplicate")],
        &split_path,
    );
    let duplicate: Vec<Box<dyn Directory>> = vec![
        Box::new(open_split_directory_from_file(&split_path).unwrap()),
        Box::new(open_split_directory_from_file(&split_path).unwrap()),
    ];
    assert!(build_synthetic_meta_json(&duplicate)
        .unwrap_err()
        .to_string()
        .contains("duplicate segment id"));

    let positioned = definition.clone().with_positions_enabled(true);
    let positioned_path = tempdir.path().join("positioned.split");
    write_split_bundle(
        &positioned,
        &[super::super::TextDocumentInput::new(2, "positioned")],
        &positioned_path,
    );
    let mismatched: Vec<Box<dyn Directory>> = vec![
        Box::new(open_split_directory_from_file(&split_path).unwrap()),
        Box::new(open_split_directory_from_file(&positioned_path).unwrap()),
    ];
    assert!(build_synthetic_meta_json(&mismatched)
        .unwrap_err()
        .to_string()
        .contains("mismatched schema or index settings"));
}

#[test]
fn prune_output_files_removes_unreferenced_files_and_keeps_directories() {
    let definition = TextIndexDefinition::new_node("Doc", "body").unwrap();
    let output = tempfile::tempdir().unwrap();
    let (index, fields) = super::super::create_disk_index(output.path(), &definition).unwrap();
    super::super::populate_index(
        &index,
        fields,
        &[super::super::TextDocumentInput::new(1, "retained")],
    )
    .unwrap();
    let stale_file = output.path().join("stale.tmp");
    fs::write(&stale_file, b"stale").unwrap();
    let nested = output.path().join("nested");
    fs::create_dir(&nested).unwrap();

    prune_unreferenced_output_files(output.path(), &index).unwrap();
    assert!(!stale_file.exists());
    assert!(nested.exists());
    assert!(output.path().join(META_JSON_FILE).exists());
    assert!(
        prune_unreferenced_output_files(&output.path().join("missing"), &index)
            .unwrap_err()
            .to_string()
            .contains("failed to list text compaction output dir")
    );
}

#[test]
fn merge_local_splits_prunes_stale_and_deleted_docs() {
    let definition =
        TextIndexDefinition::new_node("Doc", "body").expect("test text definition is valid");
    let tempdir = tempfile::tempdir().expect("tempdir");
    let split_one_path = tempdir.path().join("split-1.split");
    let split_two_path = tempdir.path().join("split-2.split");
    let output_dir = tempdir.path().join("output");
    fs::create_dir_all(&output_dir).expect("create output dir");

    write_split_bundle(
        &definition,
        &[
            super::super::TextDocumentInput::new(1, "alice old").with_logical_version(1),
            super::super::TextDocumentInput::new(2, "vector dead").with_logical_version(1),
        ],
        &split_one_path,
    );
    write_split_bundle(
        &definition,
        &[super::super::TextDocumentInput::new(1, "bob live").with_logical_version(2)],
        &split_two_path,
    );

    let live_versions = HashMap::from([(1u64, 2u64)]);
    let built = merge_local_splits(
        vec![split_one_path, split_two_path],
        &output_dir,
        SplitSchema::Ranked(definition.analyzer()),
        &live_versions,
    )
    .expect("merge local splits")
    .expect("replacement split should exist");
    let merged_split_path = tempdir.path().join("merged.split");
    fs::write(&merged_split_path, built.bytes).expect("write merged split");

    let index =
        Index::open(open_split_directory_from_file(&merged_split_path).expect("open merged split"))
            .expect("open merged index");
    register_analyzers(&index, definition.analyzer());
    let fields = lookup_schema_fields(&index.schema()).expect("resolve merged schema");
    let reader = super::super::build_reader(&index).expect("build merged reader");
    assert_eq!(reader.searcher().num_docs(), 1);

    let live_hits = super::super::test_support::search_reader(
        &reader,
        fields,
        definition.analyzer(),
        "bob",
        10,
    )
    .expect("search live doc");
    assert_eq!(live_hits.len(), 1);
    assert_eq!(live_hits[0].entity_id, 1);

    let stale_hits = super::super::test_support::search_reader(
        &reader,
        fields,
        definition.analyzer(),
        "alice",
        10,
    )
    .expect("search stale doc");
    assert!(stale_hits.is_empty());

    let deleted_hits = super::super::test_support::search_reader(
        &reader,
        fields,
        definition.analyzer(),
        "vector",
        10,
    )
    .expect("search deleted doc");
    assert!(deleted_hits.is_empty());
}

#[test]
fn merge_local_splits_returns_none_when_all_docs_are_stale() {
    let definition =
        TextIndexDefinition::new_node("Doc", "body").expect("test text definition is valid");
    let tempdir = tempfile::tempdir().expect("tempdir");
    let split_one_path = tempdir.path().join("split-1.split");
    let split_two_path = tempdir.path().join("split-2.split");
    let output_dir = tempdir.path().join("output");
    fs::create_dir_all(&output_dir).expect("create output dir");

    write_split_bundle(
        &definition,
        &[super::super::TextDocumentInput::new(1, "alice old").with_logical_version(1)],
        &split_one_path,
    );
    write_split_bundle(
        &definition,
        &[super::super::TextDocumentInput::new(1, "bob old").with_logical_version(2)],
        &split_two_path,
    );

    let built = merge_local_splits(
        vec![split_one_path, split_two_path],
        &output_dir,
        SplitSchema::Ranked(definition.analyzer()),
        &HashMap::new(),
    )
    .expect("merge local stale-only splits");

    assert!(built.is_none());
}

fn substring_split(documents: &[(u64, u64, &str)], path: &Path) {
    let built = crate::search::substring::split::build_split(
        gram::Scheme::V1,
        documents.iter().map(|(entity_id, logical_version, text)| {
            crate::search::substring::split::SubstringSplitDocument {
                entity_id: *entity_id,
                logical_version: *logical_version,
                grams: gram::index_grams(text),
            }
        }),
    )
    .unwrap()
    .unwrap();
    fs::write(path, built.bytes).unwrap();
}

/// Substring splits merge into one segment of the substring schema,
/// keep exactly the live versions and every gram of them, and a schema
/// that is not the compaction's own is corruption, never an empty merge.
#[test]
fn substring_merges_keep_live_versions_in_one_segment_and_refuse_other_schemas() {
    let tempdir = tempfile::tempdir().unwrap();
    let first = tempdir.path().join("first.split");
    let second = tempdir.path().join("second.split");
    substring_split(
        &[(1, 1, "trial NCT01234567"), (2, 1, "dead document")],
        &first,
    );
    substring_split(
        &[(1, 2, "updated hazard ratio"), (3, 2, "third doc")],
        &second,
    );
    let output_dir = tempdir.path().join("output");
    fs::create_dir_all(&output_dir).unwrap();
    let built = merge_local_splits(
        vec![first.clone(), second.clone()],
        &output_dir,
        SplitSchema::Substring(gram::Scheme::V1),
        &HashMap::from([(1, 2), (3, 2)]),
    )
    .unwrap()
    .unwrap();
    let merged = tempdir.path().join("merged.split");
    fs::write(&merged, built.bytes).unwrap();
    let index = Index::open(open_split_directory_from_file(&merged).unwrap()).unwrap();
    let fields = crate::search::substring::split::SubstringSplitFields::of(
        &index.schema(),
        gram::Scheme::V1,
    )
    .unwrap();
    assert_eq!(index.searchable_segment_ids().unwrap().len(), 1);
    let reader = super::super::build_reader(&index).unwrap();
    let searcher = reader.searcher();
    assert_eq!(searcher.num_docs(), 2);
    let holders = |code: u64| {
        let query = TermQuery::new(
            Term::from_field_u64(fields.gram_exact, code),
            IndexRecordOption::Basic,
        );
        let mut entities = searcher
            .search(&query, &tantivy::collector::DocSetCollector)
            .unwrap()
            .into_iter()
            .map(|address| {
                searcher
                    .segment_reader(address.segment_ord)
                    .fast_fields()
                    .u64(super::super::ENTITY_ID_FIELD_NAME)
                    .unwrap()
                    .first(address.doc_id)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        entities.sort_unstable();
        entities
    };
    assert_eq!(holders(gram::Gram::exact(['h', 'a', 'z']).code()), vec![1]);
    assert_eq!(holders(gram::Gram::exact(['t', 'h', 'i']).code()), vec![3]);
    // The stale version of 1 and the dead 2 are gone.
    assert!(holders(gram::Gram::exact(['N', 'C', 'T']).code()).is_empty());
    assert!(holders(gram::Gram::exact(['d', 'e', 'a']).code()).is_empty());

    let ranked = tempfile::tempdir().unwrap();
    fs::create_dir_all(ranked.path().join("output")).unwrap();
    assert!(matches!(
        merge_local_splits(
            vec![first.clone(), second.clone()],
            &ranked.path().join("output"),
            SplitSchema::Ranked(TextAnalyzerKind::Standard),
            &HashMap::new(),
        ),
        Err(HelixDbError::InvariantViolation(_))
    ));
    let definition = TextIndexDefinition::new_node("Doc", "body").unwrap();
    let texts = [1_u64, 2].map(|entity_id| {
        let path = tempdir.path().join(format!("text-{entity_id}.split"));
        write_split_bundle(
            &definition,
            &[super::super::TextDocumentInput::new(entity_id, "ranked")],
            &path,
        );
        path
    });
    let substring = tempfile::tempdir().unwrap();
    fs::create_dir_all(substring.path().join("output")).unwrap();
    assert!(matches!(
        merge_local_splits(
            texts.to_vec(),
            &substring.path().join("output"),
            SplitSchema::Substring(gram::Scheme::V1),
            &HashMap::new(),
        ),
        Err(HelixDbError::IndexCatalogCorruption(_))
    ));
}
