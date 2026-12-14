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
        let merged_split = crate::index_lifecycle::background::run(
            crate::index_lifecycle::background::Work::Merge,
            {
                let split_paths = self.split_paths.clone();
                let output_dir = self.output_dir.clone();
                let schema = self.schema;
                move || merge_local_splits(split_paths, &output_dir, schema, &live_versions)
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
    let mut versions = HashSet::new();
    for segment_reader in reader.searcher().segment_readers() {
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
            if !versions.insert((entity_id, logical_version)) {
                return Err(TextBuildCompactionError::DuplicateDocumentVersion {
                    entity_id,
                    logical_version,
                });
            }
        }
    }
    let mut versions = versions.into_iter().collect::<Vec<_>>();
    versions.sort_unstable();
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

/// Merges local splits of one schema into one single-segment split, without
/// the documents whose version `live_versions` does not name, or `None` when
/// none is left.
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
mod tests;
