//! Current-format text split inspection and bounded compaction.
//!
//! Hidden lifecycle callers materialize immutable split blobs under explicit
//! fan-in/input/temporary/output limits, inspect logical document versions,
//! and merge only after generation-qualified applied state is resolved. Active
//! compaction retains the same manifest/split codecs. Temporary paths are owned
//! by returned preparation values or function-local guards and are removed on
//! success, error, cancellation, and drop.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::{FutureExt, StreamExt, TryStreamExt};
use helix_grep::gram;
use slatedb::object_store::ObjectStore;
use tantivy::directory::MmapDirectory;
use tantivy::merge_policy::NoMergePolicy;
use tantivy::query::{BooleanQuery, Occur, TermQuery};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{Directory, Index, TantivyDocument, Term};

use crate::config::{TextAnalyzerKind, TextBackfillCompactionLimits};
use crate::error::HelixDbError;
use crate::index_lifecycle::work::SplitPruning;

use super::materialize_split_ref_to_file;
use super::overlay_directory::OverlayDirectory;
use super::split::{build_split_bundle, map_split_directory_from_file};
use super::{
    lookup_schema_fields, register_analyzers, TextSplitRef, UnpublishedTextSplit, META_JSON_FILE,
};

const MANAGED_JSON_FILE: &str = ".managed.json";
/// Input splits a compaction downloads at once. A merge of many small
/// splits (a publisher appends a few per epoch) was a run of serial GETs.
const INPUT_DOWNLOAD_CONCURRENCY: usize = 8;

/// The schema of the splits one compaction merges.
///
/// Every input must have exactly this schema: a substring split given to a
/// ranked compaction, or the reverse, is corruption.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SplitSchema {
    /// BM25 splits analyzed by one analyzer.
    Ranked(TextAnalyzerKind),
    /// Substring splits of one gram scheme.
    Substring(gram::Scheme),
}

/// The fields that identify a document version in either split schema.
#[derive(Debug, Clone, Copy)]
struct DocumentIdentityFields {
    entity_id: Field,
    logical_version: Field,
}

/// Materialized bounded build splits awaiting applied-state pruning and merge.
///
/// Preparation downloads each selected current-format split exactly once,
/// reserves input plus maximum output temporary bytes before creating files,
/// and exposes only unique `(entity_id, logical_version)` pairs. The lifecycle
/// caller resolves those pairs against generation-qualified applied state, then
/// consumes this value with [`Self::finish`] to build one unpublished unchanged
/// split. Holding the private temporary directory makes using paths after
/// cleanup unrepresentable.
pub(crate) struct PreparedTextBuildCompaction {
    _temporary_directory: tempfile::TempDir,
    split_paths: Vec<PathBuf>,
    output_dir: PathBuf,
    schema: SplitSchema,
    document_versions: Vec<(u64, u64)>,
    input_bytes: NonZeroU64,
    max_output_blob_bytes: NonZeroU64,
    pruning: SplitPruning,
}

impl PreparedTextBuildCompaction {
    /// Returns unique document identities requiring applied-state resolution.
    pub(crate) fn document_versions(&self) -> &[(u64, u64)] {
        &self.document_versions
    }

    /// Returns exact immutable split bytes materialized by preparation.
    pub(crate) const fn input_bytes(&self) -> NonZeroU64 {
        self.input_bytes
    }

    /// Prunes stale document versions and merges one unpublished unchanged split.
    ///
    /// `live_versions` must come from the same hidden generation and partition
    /// as the selected pages. An entity absent from the map is deleted from the
    /// merge output. `None` means every selected document was stale; callers
    /// must then delete the input pages without creating an output page.
    pub(crate) async fn finish(
        self,
        live_versions: HashMap<u64, u64>,
    ) -> Result<Option<UnpublishedTextSplit>, TextBuildCompactionError> {
        let mut stale_documents = Vec::new();
        let mut live_count = 0_usize;
        for &(entity_id, logical_version) in &self.document_versions {
            if live_versions.get(&entity_id).copied() == Some(logical_version) {
                live_count += 1;
            } else {
                stale_documents.push((entity_id, logical_version));
            }
        }
        if live_count == 0 {
            return Ok(None);
        }
        let merged_split = crate::index_lifecycle::background::run(
            crate::index_lifecycle::background::Work::Merge,
            {
                let split_paths = self.split_paths.clone();
                let output_dir = self.output_dir.clone();
                let schema = self.schema;
                move || {
                    merge_prepared_local_splits(split_paths, &output_dir, schema, &stale_documents)
                }
            },
        )
        .await
        .map_err(TextBuildCompactionError::Database)??;
        let Some(merged_split) = merged_split else {
            return Ok(None);
        };
        let output_bytes = NonZeroU64::new(merged_split.total_size_bytes)
            .ok_or(TextBuildCompactionError::OutputBlobEmpty)?;
        if output_bytes > self.max_output_blob_bytes {
            return Err(TextBuildCompactionError::OutputBlobExceeded {
                required: output_bytes,
                limit: self.max_output_blob_bytes,
            });
        }
        Ok(Some(UnpublishedTextSplit::from_built_split(
            merged_split,
            self.pruning,
        )))
    }
}

/// Downloads and inspects one already selected whole-page split set.
///
/// The caller performs whole-page selection; this boundary independently
/// rechecks fan-in, immutable input, and conservative temporary-disk bounds
/// before touching local disk. It writes no database, manifest, live-state, or
/// catalog record or object. [`PreparedTextBuildCompaction::finish`] also
/// performs no object I/O; the caller uploads the returned immutable payload
/// before transactionally attaching its exact split reference.
pub(crate) async fn prepare_text_build_compaction(
    store: &Arc<dyn ObjectStore>,
    db_path: &str,
    schema: SplitSchema,
    split_refs: &[TextSplitRef],
    pruning: SplitPruning,
    limits: TextBackfillCompactionLimits,
) -> Result<PreparedTextBuildCompaction, TextBuildCompactionError> {
    if split_refs.len() < 2 {
        return Err(TextBuildCompactionError::TooFewInputSplits);
    }
    if split_refs.len() > limits.max_fan_in().get() {
        return Err(TextBuildCompactionError::FanInExceeded {
            required: NonZeroU64::new(
                u64::try_from(split_refs.len())
                    .map_err(|_| TextBuildCompactionError::MeasurementOverflow)?,
            )
            .expect("a useful split set is non-empty"),
            limit: NonZeroU64::new(
                u64::try_from(limits.max_fan_in().get())
                    .map_err(|_| TextBuildCompactionError::MeasurementOverflow)?,
            )
            .expect("fan-in limits are positive"),
        });
    }
    let input_bytes = split_refs.iter().try_fold(0_u64, |total, split| {
        total
            .checked_add(split.total_size_bytes)
            .ok_or(TextBuildCompactionError::MeasurementOverflow)
    })?;
    let input_bytes =
        NonZeroU64::new(input_bytes).ok_or(TextBuildCompactionError::InputSplitBytesEmpty)?;
    if input_bytes > limits.max_input_bytes() {
        return Err(TextBuildCompactionError::InputBytesExceeded {
            required: input_bytes,
            limit: limits.max_input_bytes(),
        });
    }
    let temporary_disk_reservation = input_bytes
        .get()
        .checked_add(limits.max_output_blob_bytes().get())
        .and_then(NonZeroU64::new)
        .ok_or(TextBuildCompactionError::MeasurementOverflow)?;
    if temporary_disk_reservation > limits.max_temporary_disk_bytes() {
        return Err(TextBuildCompactionError::TemporaryDiskExceeded {
            required: temporary_disk_reservation,
            limit: limits.max_temporary_disk_bytes(),
        });
    }

    let temporary_directory = tempfile::Builder::new()
        .prefix("helix-text-build-compact-")
        .tempdir_in(std::env::temp_dir())
        .map_err(|error| {
            HelixDbError::Config(format!(
                "failed to create hidden text compaction tempdir: {error}"
            ))
        })?;
    let input_dir = temporary_directory.path().join("inputs");
    let output_dir = temporary_directory.path().join("output");
    fs::create_dir_all(&input_dir).map_err(|error| {
        HelixDbError::Config(format!(
            "failed to create hidden text compaction input dir '{}': {error}",
            input_dir.display()
        ))
    })?;
    fs::create_dir_all(&output_dir).map_err(|error| {
        HelixDbError::Config(format!(
            "failed to create hidden text compaction output dir '{}': {error}",
            output_dir.display()
        ))
    })?;
    // Boxed first: a stream of closures borrowing the inputs is not `Send`
    // for every lifetime its async-trait callers need.
    let downloads = split_refs
        .iter()
        .enumerate()
        .map(|(index, split_ref)| {
            let split_path = input_dir.join(format!("split-{index}.split"));
            async move {
                materialize_split_ref_to_file(store, db_path, split_ref, &split_path).await?;
                Ok::<_, TextBuildCompactionError>(split_path)
            }
            .boxed()
        })
        .collect::<Vec<_>>();
    // In input order: the merge numbers its segments by position.
    let split_paths = futures::stream::iter(downloads)
        .buffered(INPUT_DOWNLOAD_CONCURRENCY)
        .try_collect::<Vec<_>>()
        .await?;
    let split_paths_for_inspection = split_paths.clone();
    let output_for_inspection = output_dir.clone();
    let document_versions = crate::index_lifecycle::background::run(
        crate::index_lifecycle::background::Work::Merge,
        move || {
            inspect_local_split_document_versions(
                &split_paths_for_inspection,
                &output_for_inspection,
                schema,
            )
        },
    )
    .await
    .map_err(TextBuildCompactionError::Database)??;
    Ok(PreparedTextBuildCompaction {
        _temporary_directory: temporary_directory,
        split_paths,
        output_dir,
        schema,
        document_versions,
        input_bytes,
        max_output_blob_bytes: limits.max_output_blob_bytes(),
        pruning,
    })
}

/// Opens selected local splits and returns unique live document-version pairs.
fn inspect_local_split_document_versions(
    split_paths: &[PathBuf],
    output_dir: &Path,
    schema: SplitSchema,
) -> Result<Vec<(u64, u64)>, TextBuildCompactionError> {
    let mut input_directories: Vec<Box<dyn Directory>> = Vec::with_capacity(split_paths.len());
    for split_path in split_paths {
        input_directories.push(Box::new(map_split_directory_from_file(split_path)?));
    }
    let synthetic_meta = build_synthetic_meta_json(&input_directories)?;
    let output_directory = MmapDirectory::open(output_dir).map_err(|error| {
        HelixDbError::Config(format!(
            "failed to open hidden text compaction output dir '{}': {error}",
            output_dir.display()
        ))
    })?;
    output_directory
        .atomic_write(Path::new(META_JSON_FILE), &synthetic_meta)
        .map_err(|error| {
            HelixDbError::Config(format!(
                "failed to write hidden text compaction meta '{}': {error}",
                output_dir.display()
            ))
        })?;
    let mut overlay_stack: Vec<Box<dyn Directory>> = vec![Box::new(output_directory)];
    overlay_stack.extend(input_directories);
    let overlay = OverlayDirectory::union_of(overlay_stack);
    let (index, _) = open_overlay_index(&overlay, schema)?;
    let reader = super::build_reader(&index)?;
    let searcher = reader.searcher();
    let total_docs = usize::try_from(searcher.num_docs()).unwrap_or(0);
    let mut versions = Vec::with_capacity(total_docs);
    for segment_reader in searcher.segment_readers() {
        let entity_ids = segment_reader
            .fast_fields()
            .u64(super::ENTITY_ID_FIELD_NAME)
            .map_err(|error| {
                HelixDbError::InvariantViolation(format!(
                    "hidden text compaction entity_id fast field is unavailable: {error}"
                ))
            })?;
        let logical_versions = segment_reader
            .fast_fields()
            .u64(super::LOGICAL_VERSION_FIELD_NAME)
            .map_err(|error| {
                HelixDbError::InvariantViolation(format!(
                    "hidden text compaction logical_version fast field is unavailable: {error}"
                ))
            })?;
        let alive_bitset = segment_reader.alive_bitset();
        for document_id in 0..segment_reader.max_doc() {
            if alive_bitset
                .as_ref()
                .is_some_and(|bitset| bitset.is_deleted(document_id))
            {
                continue;
            }
            let entity_id = entity_ids.first(document_id).ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "hidden text compaction document is missing entity_id".to_string(),
                )
            })?;
            let logical_version = logical_versions.first(document_id).ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "hidden text compaction document is missing logical_version".to_string(),
                )
            })?;
            versions.push((entity_id, logical_version));
        }
    }
    versions.sort_unstable();
    for pair in versions.windows(2) {
        if pair[0] == pair[1] {
            let (entity_id, logical_version) = pair[0];
            return Err(TextBuildCompactionError::DuplicateDocumentVersion {
                entity_id,
                logical_version,
            });
        }
    }
    Ok(versions)
}

/// Hidden build compaction validation, capacity, I/O, or merge failure.
#[derive(Debug, thiserror::Error)]
pub(crate) enum TextBuildCompactionError {
    /// Useful compaction requires at least two immutable input splits.
    #[error("hidden text compaction requires at least two input splits")]
    TooFewInputSplits,
    /// Input split count exceeded configured fan-in.
    #[error("hidden text compaction needs fan-in {required} but limit is {limit}")]
    FanInExceeded {
        /// Positive required split count.
        required: NonZeroU64,
        /// Configured positive fan-in.
        limit: NonZeroU64,
    },
    /// Selected input declared an invalid zero byte total.
    #[error("hidden text compaction input split bytes must be positive")]
    InputSplitBytesEmpty,
    /// Referenced immutable input exceeded configured bytes.
    #[error("hidden text compaction needs {required} input bytes but limit is {limit}")]
    InputBytesExceeded {
        /// Positive referenced input bytes.
        required: NonZeroU64,
        /// Configured positive input ceiling.
        limit: NonZeroU64,
    },
    /// Conservative input-plus-output reservation exceeded temporary storage.
    #[error("hidden text compaction needs {required} temporary bytes but limit is {limit}")]
    TemporaryDiskExceeded {
        /// Positive temporary reservation.
        required: NonZeroU64,
        /// Configured positive temporary ceiling.
        limit: NonZeroU64,
    },
    /// Merge unexpectedly produced an empty encoded split.
    #[error("hidden text compaction output split bytes must be positive")]
    OutputBlobEmpty,
    /// Produced split exceeded configured immutable output bytes.
    #[error("hidden text compaction needs {required} output bytes but limit is {limit}")]
    OutputBlobExceeded {
        /// Positive produced split bytes.
        required: NonZeroU64,
        /// Configured positive output ceiling.
        limit: NonZeroU64,
    },
    /// Same entity/version appeared more than once across selected splits.
    #[error("duplicate hidden text document {entity_id} at logical version {logical_version}")]
    DuplicateDocumentVersion {
        /// Duplicated entity ID.
        entity_id: u64,
        /// Duplicated logical version.
        logical_version: u64,
    },
    /// Checked count or byte arithmetic overflowed `u64`.
    #[error("hidden text compaction measurement overflowed u64")]
    MeasurementOverflow,
    /// Existing split materialization, Tantivy inspection, or local merge failed.
    #[error(transparent)]
    Database(#[from] HelixDbError),
}

/// Merges local splits whose synthetic `meta.json` is already materialized in
/// `output_dir` and whose stale document list was already resolved from
/// `inspect_local_split_document_versions`.
fn merge_prepared_local_splits(
    split_paths: Vec<std::path::PathBuf>,
    output_dir: &Path,
    schema: SplitSchema,
    stale_documents: &[(u64, u64)],
) -> Result<Option<super::split::BuiltTextSplit>, HelixDbError> {
    let mut input_directories: Vec<Box<dyn Directory>> = Vec::with_capacity(split_paths.len());
    for split_path in &split_paths {
        input_directories.push(Box::new(map_split_directory_from_file(split_path)?));
    }

    let output_directory = MmapDirectory::open(output_dir).map_err(|err| {
        HelixDbError::Config(format!(
            "failed to open text compaction output dir '{}': {err}",
            output_dir.display()
        ))
    })?;

    let mut overlay_stack: Vec<Box<dyn Directory>> = vec![Box::new(output_directory)];
    overlay_stack.extend(input_directories);
    let overlay = OverlayDirectory::union_of(overlay_stack);

    let (mut index, fields) = open_overlay_index(&overlay, schema)?;
    if !stale_documents.is_empty() {
        apply_stale_document_deletes(&index, fields, stale_documents)?;
        index = open_overlay_index(&overlay, schema)?.0;
        let reader = super::build_reader(&index)?;
        if reader.searcher().num_docs() == 0 {
            return Ok(None);
        }
    }

    let segment_ids = index
        .searchable_segment_metas()
        .map_err(|err| {
            HelixDbError::Config(format!("failed to inspect text compaction segments: {err}"))
        })?
        .into_iter()
        .map(|segment_meta| segment_meta.id())
        .collect::<Vec<_>>();

    let mut writer: tantivy::IndexWriter<TantivyDocument> = index
        .writer_with_num_threads(1, 15_000_000)
        .map_err(|err| {
            HelixDbError::Config(format!("failed to open text compaction writer: {err}"))
        })?;
    writer.set_merge_policy(Box::new(NoMergePolicy));
    writer.merge(&segment_ids).wait().map_err(|err| {
        HelixDbError::Config(format!("failed to merge text compaction segments: {err}"))
    })?;
    drop(writer);

    let (merged_index, _) = open_overlay_index(&overlay, schema)?;
    prune_unreferenced_output_files(output_dir, &merged_index)?;
    build_split_bundle(output_dir).map(Some)
}

/// Merges local splits of one schema into one single-segment split, without
/// the documents whose version `live_versions` does not name, or `None` when
/// none is left.
#[cfg(test)]
fn merge_local_splits(
    split_paths: Vec<std::path::PathBuf>,
    output_dir: &Path,
    schema: SplitSchema,
    live_versions: &HashMap<u64, u64>,
) -> Result<Option<super::split::BuiltTextSplit>, HelixDbError> {
    let mut input_directories: Vec<Box<dyn Directory>> = Vec::with_capacity(split_paths.len());
    for split_path in &split_paths {
        input_directories.push(Box::new(map_split_directory_from_file(split_path)?));
    }

    let synthetic_meta = build_synthetic_meta_json(&input_directories)?;
    let output_directory = MmapDirectory::open(output_dir).map_err(|err| {
        HelixDbError::Config(format!(
            "failed to open text compaction output dir '{}': {err}",
            output_dir.display()
        ))
    })?;
    output_directory
        .atomic_write(Path::new(META_JSON_FILE), &synthetic_meta)
        .map_err(|err| {
            HelixDbError::Config(format!(
                "failed to write synthetic text compaction meta.json '{}': {err}",
                output_dir.display()
            ))
        })?;

    let mut overlay_stack: Vec<Box<dyn Directory>> = vec![Box::new(output_directory.clone())];
    overlay_stack.extend(input_directories);
    let overlay = OverlayDirectory::union_of(overlay_stack);

    let (mut index, fields) = open_overlay_index(&overlay, schema)?;
    let stale_documents = collect_stale_documents(&index, fields, live_versions)?;
    if !stale_documents.is_empty() {
        apply_stale_document_deletes(&index, fields, &stale_documents)?;
        index = open_overlay_index(&overlay, schema)?.0;
    }

    let reader = super::build_reader(&index)?;
    if reader.searcher().num_docs() == 0 {
        return Ok(None);
    }

    let segment_ids = index
        .searchable_segment_metas()
        .map_err(|err| {
            HelixDbError::Config(format!("failed to inspect text compaction segments: {err}"))
        })?
        .into_iter()
        .map(|segment_meta| segment_meta.id())
        .collect::<Vec<_>>();

    let mut writer: tantivy::IndexWriter<TantivyDocument> = index
        .writer_with_num_threads(1, 15_000_000)
        .map_err(|err| {
            HelixDbError::Config(format!("failed to open text compaction writer: {err}"))
        })?;
    writer.set_merge_policy(Box::new(NoMergePolicy));
    writer.merge(&segment_ids).wait().map_err(|err| {
        HelixDbError::Config(format!("failed to merge text compaction segments: {err}"))
    })?;
    drop(writer);

    let (merged_index, _) = open_overlay_index(&overlay, schema)?;
    prune_unreferenced_output_files(output_dir, &merged_index)?;
    build_split_bundle(output_dir).map(Some)
}

/// Opens merged inputs as one index and resolves its document identity
/// fields. The schema must be exactly `schema`'s: anything else is
/// corruption.
fn open_overlay_index(
    overlay: &OverlayDirectory,
    schema: SplitSchema,
) -> Result<(Index, DocumentIdentityFields), HelixDbError> {
    let index = Index::open(overlay.clone()).map_err(|err| {
        HelixDbError::Config(format!("failed to open text compaction index: {err}"))
    })?;
    let fields = match schema {
        SplitSchema::Ranked(analyzer) => {
            register_analyzers(&index, analyzer);
            let fields = lookup_schema_fields(&index.schema())?;
            DocumentIdentityFields {
                entity_id: fields.entity_id,
                logical_version: fields.logical_version,
            }
        }
        SplitSchema::Substring(scheme) => {
            let fields =
                crate::search::substring::split::SubstringSplitFields::of(&index.schema(), scheme)?;
            DocumentIdentityFields {
                entity_id: fields.entity_id,
                logical_version: fields.logical_version,
            }
        }
    };
    Ok((index, fields))
}

#[cfg(test)]
fn collect_stale_documents(
    index: &Index,
    fields: DocumentIdentityFields,
    live_versions: &HashMap<u64, u64>,
) -> Result<Vec<(u64, u64)>, HelixDbError> {
    let logical_version_field = fields.logical_version;
    let reader = super::build_reader(index)?;
    let searcher = reader.searcher();
    let mut stale_documents = Vec::new();

    for segment_reader in searcher.segment_readers() {
        let entity_ids = segment_reader
            .fast_fields()
            .u64(super::ENTITY_ID_FIELD_NAME)
            .map_err(|err| {
                HelixDbError::InvariantViolation(format!(
                    "text compaction fast field '{}' is unavailable: {err}",
                    super::ENTITY_ID_FIELD_NAME
                ))
            })?;
        let logical_versions = segment_reader
            .fast_fields()
            .u64(super::LOGICAL_VERSION_FIELD_NAME)
            .map_err(|err| {
                HelixDbError::InvariantViolation(format!(
                    "text compaction fast field '{}' is unavailable: {err}",
                    super::LOGICAL_VERSION_FIELD_NAME
                ))
            })?;
        let alive_bitset = segment_reader.alive_bitset();

        for doc_id in 0..segment_reader.max_doc() {
            if alive_bitset
                .as_ref()
                .map(|bitset| bitset.is_deleted(doc_id))
                .unwrap_or(false)
            {
                continue;
            }
            let entity_id = entity_ids.first(doc_id).ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "text compaction document is missing the entity_id field".into(),
                )
            })?;
            let logical_version = logical_versions.first(doc_id).ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "text compaction document is missing the logical_version field".into(),
                )
            })?;
            if live_versions.get(&entity_id).copied() != Some(logical_version) {
                stale_documents.push((entity_id, logical_version));
            }
        }
    }

    let _ = logical_version_field;
    Ok(stale_documents)
}

fn apply_stale_document_deletes(
    index: &Index,
    fields: DocumentIdentityFields,
    stale_documents: &[(u64, u64)],
) -> Result<(), HelixDbError> {
    if stale_documents.is_empty() {
        return Ok(());
    }
    let logical_version_field = fields.logical_version;
    let mut writer: tantivy::IndexWriter<TantivyDocument> = index
        .writer_with_num_threads(1, 15_000_000)
        .map_err(|err| {
            HelixDbError::Config(format!(
                "failed to open text compaction delete writer: {err}"
            ))
        })?;
    writer.set_merge_policy(Box::new(NoMergePolicy));
    for (entity_id, logical_version) in stale_documents {
        let query = BooleanQuery::new(vec![
            (
                Occur::Must,
                Box::new(TermQuery::new(
                    Term::from_field_u64(fields.entity_id, *entity_id),
                    IndexRecordOption::Basic,
                )) as Box<dyn tantivy::query::Query>,
            ),
            (
                Occur::Must,
                Box::new(TermQuery::new(
                    Term::from_field_u64(logical_version_field, *logical_version),
                    IndexRecordOption::Basic,
                )) as Box<dyn tantivy::query::Query>,
            ),
        ]);
        writer.delete_query(Box::new(query)).map_err(|err| {
            HelixDbError::Config(format!("failed to queue stale text document delete: {err}"))
        })?;
    }
    writer.commit().map_err(|err| {
        HelixDbError::Config(format!(
            "failed to commit stale text document deletes: {err}"
        ))
    })?;
    Ok(())
}

fn prune_unreferenced_output_files(output_dir: &Path, index: &Index) -> Result<(), HelixDbError> {
    let mut referenced_files = index
        .searchable_segment_metas()
        .map_err(|err| {
            HelixDbError::Config(format!(
                "failed to inspect text compaction output segments: {err}"
            ))
        })?
        .into_iter()
        .flat_map(|segment_meta| segment_meta.list_files())
        .collect::<HashSet<_>>();
    referenced_files.insert(PathBuf::from(META_JSON_FILE));
    referenced_files.insert(PathBuf::from(MANAGED_JSON_FILE));

    for entry in fs::read_dir(output_dir).map_err(|err| {
        HelixDbError::Config(format!(
            "failed to list text compaction output dir '{}': {err}",
            output_dir.display()
        ))
    })? {
        let entry = entry.map_err(|err| {
            HelixDbError::Config(format!(
                "failed to read text compaction output dir entry '{}': {err}",
                output_dir.display()
            ))
        })?;
        let file_type = entry.file_type().map_err(|err| {
            HelixDbError::Config(format!(
                "failed to read text compaction output file type '{}': {err}",
                entry.path().display()
            ))
        })?;
        if !file_type.is_file() {
            continue;
        }
        let relative_path = PathBuf::from(entry.file_name());
        if referenced_files.contains(&relative_path) {
            continue;
        }
        fs::remove_file(entry.path()).map_err(|err| {
            HelixDbError::Config(format!(
                "failed to remove stale text compaction output file '{}': {err}",
                entry.path().display()
            ))
        })?;
    }
    Ok(())
}

fn build_synthetic_meta_json(directories: &[Box<dyn Directory>]) -> Result<Vec<u8>, HelixDbError> {
    if directories.is_empty() {
        return Err(HelixDbError::Config(
            "cannot build synthetic meta.json for zero text splits".into(),
        ));
    }

    let mut synthetic_meta: Option<tantivy::index::IndexMeta> = None;
    let mut seen_segment_ids = std::collections::HashSet::new();
    for directory in directories {
        let index = Index::open(directory.box_clone()).map_err(|err| {
            HelixDbError::Config(format!(
                "failed to open split while building synthetic text compaction meta: {err}"
            ))
        })?;
        let meta = index.load_metas().map_err(|err| {
            HelixDbError::Config(format!(
                "failed to read split metadata while building synthetic text compaction meta: {err}"
            ))
        })?;
        if let Some(existing) = synthetic_meta.as_mut() {
            if existing.schema != meta.schema || existing.index_settings != meta.index_settings {
                return Err(HelixDbError::Config(
                    "cannot compact text splits with mismatched schema or index settings".into(),
                ));
            }
            for segment in meta.segments {
                let segment_id = segment.id();
                if !seen_segment_ids.insert(segment_id) {
                    return Err(HelixDbError::Config(format!(
                        "cannot compact text splits with duplicate segment id {segment_id}"
                    )));
                }
                existing.segments.push(segment);
            }
            existing.opstamp = existing.opstamp.max(meta.opstamp);
            if existing.payload != meta.payload {
                existing.payload = None;
            }
        } else {
            let meta = meta;
            seen_segment_ids.extend(meta.segments.iter().map(|segment| segment.id()));
            synthetic_meta = Some(meta);
        }
    }

    serde_json::to_vec(&synthetic_meta.ok_or_else(|| {
        HelixDbError::Config("failed to assemble synthetic text compaction meta.json".into())
    })?)
    .map_err(|err| {
        HelixDbError::Config(format!(
            "failed to encode synthetic text compaction meta.json: {err}"
        ))
    })
}

#[cfg(test)]
mod tests {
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
        let (index, fields) = super::super::create_disk_index(index_dir.path(), definition)
            .expect("create disk index");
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

        let index = Index::open(
            open_split_directory_from_file(&merged_split_path).expect("open merged split"),
        )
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
}
