use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, VecDeque};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use slatedb::{Db, DbSnapshot, DbTransaction};
use tempfile::TempDir;

use super::{
    build_artifact_row, build_artifact_row_bytes, checked_add, corruption, decode_source,
    initial_partition_scan, load_operation_index, operation_error, progressed_build,
    scoped_index_key, work_error, PreparedTextWrite, TextStorageRuntime,
};
use crate::config::{ActiveTextMutationLimits, IndexLifecycleScanTuning, SearchIndexBatchLimits};
use crate::encoding::property;
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::ManagedIndexKey as IndexKey;
use crate::encoding::v2::keys::{
    IndexEntity, IndexEntityStateKey, IndexOperationQueueKey, PartitionFingerprint, RecordKind,
    ScopedKey, TextEntityStateKey, TextManifestRootKey,
};
use crate::encoding::v2::values::{
    encode_applied_state, encode_corpus_statistics, encode_manifest_root, encode_statistics_entity,
    encode_term_statistics, encode_text_entity_state,
};
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::label_source::{
    cursor_id, label_layout, label_members, source_key, upper_id, LabelRead, LabelSource,
    ReadBounds,
};
use crate::index_lifecycle::outbox::IndexOperationStepResult;
use crate::index_lifecycle::text::statistics::{corpus_key, marker_key, term_key};
use crate::index_lifecycle::work::{
    self, AppliedEntityStateValue, AppliedFamilyState, TextEntityStateValue, TextPartition,
};
use crate::index_lifecycle::{
    IndexCursor, IndexElementKind, IndexEntityId, IndexGenerationId, IndexId,
    IndexOperationProgress, IndexOperationRecord, IndexOperationRevision, OperationCounters,
    SourceScanProgress, TextBuildProgress, TextBuildStage, TextLogicalVersion,
    ValidatedDynamicIndexDefinition, ValidatedTextIndexDefinition,
};
use crate::search::text::{AnalyzedTextDocumentInput, IndexedTextAnalysis};
use crate::transaction::Mutation;

const QUIESCENT_SORT_BUFFER_BYTES: u64 = 8 * 1024 * 1024;
const QUIESCENT_OPEN_PARTITION_STATS_BYTES: u64 = 4 * 1024 * 1024;
const QUIESCENT_READ_RUN_IDS: usize = 4_096;
const QUIESCENT_MERGE_READER_BUFFER: usize = 64 * 1024;
const QUIESCENT_RUN_WRITER_BUFFER: usize = 256 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct QuiescentGenerationKey {
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
}

impl QuiescentGenerationKey {
    pub(super) const fn new(scope: DataScope, operation: &IndexOperationRecord) -> Self {
        Self {
            scope,
            index_id: operation.index_id(),
            generation: operation.generation(),
        }
    }
}

#[derive(Clone, Default)]
pub(super) struct QuiescentBuildRegistry {
    builds: Arc<Mutex<HashMap<QuiescentGenerationKey, QuiescentTextBuild>>>,
}

impl QuiescentBuildRegistry {
    pub(super) fn take(&self, key: QuiescentGenerationKey) -> Option<QuiescentTextBuild> {
        let Ok(mut guard) = self.builds.lock() else {
            return None;
        };
        guard.remove(&key)
    }

    pub(super) fn put(&self, key: QuiescentGenerationKey, build: QuiescentTextBuild) {
        if let Ok(mut guard) = self.builds.lock() {
            guard.insert(key, build);
        }
    }

    pub(super) fn remove(&self, key: QuiescentGenerationKey) {
        if let Ok(mut guard) = self.builds.lock() {
            guard.remove(&key);
        }
    }
}

pub(crate) struct PreparedQuiescentSourceStep {
    source_operation: IndexOperationRecord,
    expected_before_seq: u64,
    writes: Vec<PreparedTextWrite>,
    result: IndexOperationStepResult,
    source_bytes_read: u64,
    registry: QuiescentBuildRegistry,
    key: QuiescentGenerationKey,
    next_build: Option<QuiescentTextBuild>,
}

impl PreparedQuiescentSourceStep {
    pub(crate) const fn source_bytes_read(&self) -> u64 {
        self.source_bytes_read
    }

    pub(crate) fn stage(
        &self,
        _db: &Db,
        transaction: &DbTransaction,
        operation: &IndexOperationRecord,
    ) -> Result<IndexOperationStepResult> {
        if operation != &self.source_operation {
            return Err(corruption(
                "prepared quiescent text source step no longer matches its claimed operation",
            ));
        }
        for write in &self.writes {
            write.stage(transaction)?;
        }
        Ok(self.result.clone())
    }

    pub(crate) fn after_commit(
        self,
        commit_seq: Option<u64>,
        next_revision: Option<IndexOperationRevision>,
    ) {
        let Some(mut build) = self.next_build else {
            return;
        };
        let Some(commit_seq) = commit_seq else {
            return;
        };
        let Some(next_revision) = next_revision else {
            return;
        };
        if commit_seq != self.expected_before_seq.saturating_add(1) {
            return;
        }
        build.last_committed_seq = commit_seq;
        build.expected_revision = next_revision;
        self.registry.put(self.key, build);
    }
}

pub(crate) struct PreparedQuiescentPartitionUpload {
    source_operation: IndexOperationRecord,
    expected_before_seq: u64,
    progress: IndexOperationProgress,
    artifact: Option<(Bytes, Bytes)>,
    lifecycle_writes: Vec<PreparedTextWrite>,
    uploaded_bytes: u64,
    registry: QuiescentBuildRegistry,
    key: QuiescentGenerationKey,
    next_build: Option<QuiescentTextBuild>,
}

impl PreparedQuiescentPartitionUpload {
    pub(crate) const fn uploaded_bytes(&self) -> u64 {
        self.uploaded_bytes
    }

    pub(crate) async fn stage(
        &self,
        db: &Db,
        transaction: &DbTransaction,
        operation: &IndexOperationRecord,
    ) -> Result<IndexOperationStepResult> {
        if operation != &self.source_operation {
            return Err(corruption(
                "prepared quiescent text partition upload no longer matches its claimed operation",
            ));
        }
        if db.snapshot()?.seq() != self.expected_before_seq {
            return Ok(IndexOperationStepResult::TransientFailure);
        }
        if let Some((artifact_key, _)) = &self.artifact
            && transaction.get(artifact_key).await?.is_some()
        {
            return Err(corruption(
                "prepared quiescent text partition upload targets an occupied artifact key",
            ));
        }
        for write in &self.lifecycle_writes {
            write.stage(transaction)?;
        }
        if let Some((artifact_key, artifact_value)) = &self.artifact {
            Mutation::put(transaction, artifact_key, artifact_value)?;
        }
        Ok(IndexOperationStepResult::Progressed(self.progress.clone()))
    }

    pub(crate) fn after_commit(
        self,
        commit_seq: Option<u64>,
        next_revision: Option<IndexOperationRevision>,
    ) {
        let Some(mut build) = self.next_build else {
            return;
        };
        let Some(commit_seq) = commit_seq else {
            return;
        };
        let Some(next_revision) = next_revision else {
            return;
        };
        if commit_seq != self.expected_before_seq.saturating_add(1) {
            return;
        }
        build.last_committed_seq = commit_seq;
        build.expected_revision = next_revision;
        self.registry.put(self.key, build);
    }
}

#[derive(Clone)]
struct StagedDocument {
    partition_fingerprint: PartitionFingerprint,
    entity: IndexEntity,
    partition: TextPartition,
    analyzed: IndexedTextAnalysis,
    graph_input_bytes: u64,
}

impl StagedDocument {
    fn sort_key(&self) -> ([u8; 32], u8, u64) {
        (
            *self.partition_fingerprint.as_bytes(),
            self.entity.kind as u8,
            self.entity.id.get(),
        )
    }

    fn estimated_memory_bytes(&self) -> u64 {
        let partition_bytes = match &self.partition {
            TextPartition::Unpartitioned => 1_u64,
            TextPartition::TenantValue(bytes) => bytes.len() as u64,
        };
        let token_bytes = self
            .analyzed
            .statistics()
            .token_count
            .saturating_mul(64)
            .saturating_add(self.graph_input_bytes);
        token_bytes
            .saturating_add(partition_bytes)
            .saturating_add(128)
    }

    fn encode_record(&self, out: &mut Vec<u8>) -> Result<()> {
        out.clear();
        out.extend_from_slice(&[0_u8; 4]);
        out.extend_from_slice(self.partition_fingerprint.as_bytes());
        out.push(self.entity.kind as u8);
        out.extend_from_slice(&self.entity.id.get().to_le_bytes());
        out.extend_from_slice(&self.graph_input_bytes.to_le_bytes());
        match &self.partition {
            TextPartition::Unpartitioned => out.push(0),
            TextPartition::TenantValue(bytes) => {
                out.push(1);
                let len = u32::try_from(bytes.len())
                    .map_err(|_| corruption("staged tenant partition length exceeds u32"))?;
                out.extend_from_slice(&len.to_le_bytes());
                out.extend_from_slice(bytes);
            }
        }
        self.analyzed.encode_for_staging(out)?;
        let body_len = u32::try_from(out.len().saturating_sub(4))
            .map_err(|_| corruption("staged document record exceeds u32"))?;
        out[0..4].copy_from_slice(&body_len.to_le_bytes());
        Ok(())
    }

    fn decode_record(bytes: &[u8]) -> Result<Self> {
        let truncated = || corruption("truncated staged document record");
        if bytes.len() < 50 {
            return Err(truncated());
        }
        let fingerprint_bytes: [u8; 32] = bytes[0..32].try_into().map_err(|_| truncated())?;
        let partition_fingerprint = PartitionFingerprint::new(fingerprint_bytes);
        let entity_kind = match bytes[32] {
            k if k == IndexElementKind::Node as u8 => IndexElementKind::Node,
            k if k == IndexElementKind::Edge as u8 => IndexElementKind::Edge,
            _ => return Err(corruption("invalid staged entity kind")),
        };
        let entity_id_raw = u64::from_le_bytes(bytes[33..41].try_into().map_err(|_| truncated())?);
        let entity_id = IndexEntityId::new(entity_id_raw);
        let graph_input_bytes =
            u64::from_le_bytes(bytes[41..49].try_into().map_err(|_| truncated())?);
        let mut offset = 50_usize;
        let partition = match bytes[49] {
            0 => TextPartition::Unpartitioned,
            1 => {
                let len_end = offset.checked_add(4).ok_or_else(truncated)?;
                let len_slice = bytes.get(offset..len_end).ok_or_else(truncated)?;
                let len =
                    u32::from_le_bytes(len_slice.try_into().map_err(|_| truncated())?) as usize;
                let value_end = len_end.checked_add(len).ok_or_else(truncated)?;
                let value_slice = bytes.get(len_end..value_end).ok_or_else(truncated)?;
                offset = value_end;
                TextPartition::try_tenant_value(Bytes::copy_from_slice(value_slice))
                    .map_err(work_error)?
            }
            _ => return Err(corruption("invalid staged partition tag")),
        };
        let analysis_slice = bytes.get(offset..).ok_or_else(truncated)?;
        let analyzed = IndexedTextAnalysis::decode_from_staging(analysis_slice)?;
        Ok(Self {
            partition_fingerprint,
            entity: IndexEntity {
                kind: entity_kind,
                id: entity_id,
            },
            partition,
            analyzed,
            graph_input_bytes,
        })
    }
}

enum QuiescentRunStore {
    InMemory(Arc<Vec<StagedDocument>>),
    Spilled {
        _tempdir: TempDir,
        run_paths: Vec<PathBuf>,
    },
}

impl QuiescentRunStore {
    fn open_reader(&self) -> Result<StagedStreamReader> {
        match self {
            Self::InMemory(docs) => Ok(StagedStreamReader::InMemory {
                docs: Arc::clone(docs),
                index: 0,
            }),
            Self::Spilled { run_paths, .. } => {
                let mut readers = Vec::with_capacity(run_paths.len());
                let mut heap = BinaryHeap::new();
                for (run_index, path) in run_paths.iter().enumerate() {
                    let file = File::open(path).map_err(|error| {
                        HelixDbError::Config(format!("failed to open staged run file: {error}"))
                    })?;
                    let mut reader = BufReader::with_capacity(QUIESCENT_MERGE_READER_BUFFER, file);
                    if let Some(doc) = read_next_record(&mut reader)? {
                        heap.push(HeapEntry { run_index, doc });
                    }
                    readers.push(reader);
                }
                Ok(StagedStreamReader::Merge {
                    readers,
                    heap,
                    peeked: None,
                })
            }
        }
    }
}

struct HeapEntry {
    run_index: usize,
    doc: StagedDocument,
}

impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.doc.sort_key() == other.doc.sort_key() && self.run_index == other.run_index
    }
}

impl Eq for HeapEntry {}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .doc
            .sort_key()
            .cmp(&self.doc.sort_key())
            .then_with(|| other.run_index.cmp(&self.run_index))
    }
}

enum StagedStreamReader {
    InMemory {
        docs: Arc<Vec<StagedDocument>>,
        index: usize,
    },
    Merge {
        readers: Vec<BufReader<File>>,
        heap: BinaryHeap<HeapEntry>,
        peeked: Option<Box<StagedDocument>>,
    },
}

impl StagedStreamReader {
    fn peek(&mut self) -> Result<Option<&StagedDocument>> {
        match self {
            Self::InMemory { docs, index } => Ok(docs.get(*index)),
            Self::Merge {
                readers,
                heap,
                peeked,
            } => {
                if peeked.is_none()
                    && let Some(entry) = heap.pop()
                {
                    if let Some(next) = read_next_record(&mut readers[entry.run_index])? {
                        heap.push(HeapEntry {
                            run_index: entry.run_index,
                            doc: next,
                        });
                    }
                    *peeked = Some(Box::new(entry.doc));
                }
                Ok(peeked.as_deref())
            }
        }
    }

    fn next(&mut self) -> Result<Option<StagedDocument>> {
        match self {
            Self::InMemory { docs, index } => {
                let Some(doc) = docs.get(*index).cloned() else {
                    return Ok(None);
                };
                *index += 1;
                Ok(Some(doc))
            }
            Self::Merge {
                readers,
                heap,
                peeked,
            } => {
                if let Some(doc) = peeked.take() {
                    return Ok(Some(*doc));
                }
                let Some(entry) = heap.pop() else {
                    return Ok(None);
                };
                if let Some(next) = read_next_record(&mut readers[entry.run_index])? {
                    heap.push(HeapEntry {
                        run_index: entry.run_index,
                        doc: next,
                    });
                }
                Ok(Some(entry.doc))
            }
        }
    }

    fn is_exhausted(&mut self) -> Result<bool> {
        Ok(self.peek()?.is_none())
    }
}

fn read_next_record(reader: &mut BufReader<File>) -> Result<Option<StagedDocument>> {
    let mut len_buf = [0_u8; 4];
    let mut read = 0_usize;
    while read < 4 {
        let n = reader.read(&mut len_buf[read..]).map_err(|error| {
            HelixDbError::Config(format!("failed to read staged run length: {error}"))
        })?;
        if n == 0 {
            if read == 0 {
                return Ok(None);
            }
            return Err(corruption("truncated staged run length prefix"));
        }
        read += n;
    }
    let body_len = u32::from_le_bytes(len_buf) as usize;
    let mut body = vec![0_u8; body_len];
    reader.read_exact(&mut body).map_err(|error| {
        HelixDbError::Config(format!("failed to read staged run record: {error}"))
    })?;
    StagedDocument::decode_record(&body).map(Some)
}

struct OpenPartitionStats {
    partition: TextPartition,
    fingerprint: PartitionFingerprint,
    document_count: u64,
    total_token_count: u64,
    term_counts: BTreeMap<Bytes, u64>,
    retained_bytes: u64,
}

impl OpenPartitionStats {
    fn new(partition: TextPartition, fingerprint: PartitionFingerprint) -> Self {
        Self {
            partition,
            fingerprint,
            document_count: 0,
            total_token_count: 0,
            term_counts: BTreeMap::new(),
            retained_bytes: 0,
        }
    }

    fn add_document(&mut self, token_count: u64, unique_terms: &[Bytes]) -> Result<()> {
        self.document_count = self
            .document_count
            .checked_add(1)
            .ok_or_else(|| corruption("quiescent partition document count overflowed"))?;
        self.total_token_count = self
            .total_token_count
            .checked_add(token_count)
            .ok_or_else(|| corruption("quiescent partition token count overflowed"))?;
        for term in unique_terms {
            if let Some(count) = self.term_counts.get_mut(term) {
                *count = count
                    .checked_add(1)
                    .ok_or_else(|| corruption("quiescent term frequency overflowed"))?;
            } else {
                let entry_bytes = (term.len() as u64).saturating_add(64);
                self.retained_bytes = self.retained_bytes.saturating_add(entry_bytes);
                self.term_counts.insert(term.clone(), 1);
            }
        }
        Ok(())
    }
}

enum QuiescentPhase {
    SourceWrite {
        reader: StagedStreamReader,
        open_partition: Option<OpenPartitionStats>,
        expected_cursor: Option<IndexCursor>,
    },
    PartitionUpload {
        reader: StagedStreamReader,
        expected_cursor: Option<IndexCursor>,
        created_root_for: Option<PartitionFingerprint>,
    },
}

pub(super) struct QuiescentTextBuild {
    last_committed_seq: u64,
    expected_revision: IndexOperationRevision,
    source_bytes_read_pending: u64,
    not_indexed: VecDeque<(u64, u64)>,
    runs: QuiescentRunStore,
    phase: QuiescentPhase,
}

impl QuiescentTextBuild {
    fn verify_continuation(
        &self,
        db: &Db,
        operation: &IndexOperationRecord,
    ) -> Result<Option<u64>> {
        let Some(rev_delta) = operation
            .operation_revision()
            .get()
            .checked_sub(self.expected_revision.get())
        else {
            return Ok(None);
        };
        let current_seq = db.snapshot()?.seq();
        let expected_seq = match rev_delta {
            0 => self.last_committed_seq,
            1 => self.last_committed_seq.saturating_add(1),
            _ => return Ok(None),
        };
        if current_seq != expected_seq {
            return Ok(None);
        }
        Ok(Some(current_seq))
    }
}

async fn prefix_is_empty(snapshot: &DbSnapshot, prefix: &Bytes) -> Result<bool> {
    let mut rows = snapshot.scan_prefix(prefix, ..).await?;
    Ok(rows.next().await?.is_none())
}

async fn generation_is_clean_and_quiescent(
    snapshot: &DbSnapshot,
    scope: DataScope,
    operation: &IndexOperationRecord,
) -> Result<bool> {
    let index_id = operation.index_id();
    let generation = operation.generation();
    let queue_key = scoped_index_key(
        scope,
        ScopedKey::IndexOperationQueue(IndexOperationQueueKey {
            index_id,
            generation,
        }),
    );
    if snapshot.get(&queue_key).await?.is_some() {
        return Ok(false);
    }
    const CLEAN_KINDS: &[RecordKind] = &[
        RecordKind::TextEntityState,
        RecordKind::AppliedState,
        RecordKind::TextStatisticsEntity,
        RecordKind::TextCorpusStatistics,
        RecordKind::TextTermStatistics,
        RecordKind::TextBuildArtifact,
        RecordKind::TextManifestRoot,
        RecordKind::IndexOperationRow,
    ];
    for &kind in CLEAN_KINDS {
        let prefix = IndexKey::data_prefix(
            scope,
            ScopedKey::generation_prefix(kind, index_id, generation),
        );
        if !prefix_is_empty(snapshot, &prefix).await? {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn spill_sorted_run(
    tempdir: &mut Option<TempDir>,
    run_paths: &mut Vec<PathBuf>,
    total_temp_bytes: &mut u64,
    max_temp_bytes: u64,
    buffer: &mut Vec<StagedDocument>,
) -> Result<bool> {
    if buffer.is_empty() {
        return Ok(true);
    }
    let dir = match tempdir {
        Some(dir) => dir,
        None => {
            let created = tokio::task::spawn_blocking(|| {
                tempfile::Builder::new()
                    .prefix("helix-text-quiescent-")
                    .tempdir()
            })
            .await
            .map_err(|error| {
                HelixDbError::Config(format!("quiescent tempdir task failed: {error}"))
            })?
            .map_err(|error| {
                HelixDbError::Config(format!("failed to create quiescent tempdir: {error}"))
            })?;
            tempdir.insert(created)
        }
    };
    let path = dir.path().join(format!("run-{:05}.bin", run_paths.len()));
    let mut batch = std::mem::take(buffer);
    let starting_bytes = *total_temp_bytes;
    let spill_path = path.clone();
    let spilled_bytes = tokio::task::spawn_blocking(move || -> Result<Option<u64>> {
        batch.sort_unstable_by_key(StagedDocument::sort_key);
        let file = File::create(&spill_path).map_err(|error| {
            HelixDbError::Config(format!("failed to create quiescent run file: {error}"))
        })?;
        let mut writer = BufWriter::with_capacity(QUIESCENT_RUN_WRITER_BUFFER, file);
        let mut encoded = Vec::with_capacity(4096);
        let mut next_total = starting_bytes;
        for doc in batch.drain(..) {
            doc.encode_record(&mut encoded)?;
            next_total = next_total.saturating_add(encoded.len() as u64);
            if next_total > max_temp_bytes {
                return Ok(None);
            }
            writer.write_all(&encoded).map_err(|error| {
                HelixDbError::Config(format!("failed to write quiescent run file: {error}"))
            })?;
        }
        writer.flush().map_err(|error| {
            HelixDbError::Config(format!("failed to flush quiescent run file: {error}"))
        })?;
        Ok(Some(next_total))
    })
    .await
    .map_err(|error| HelixDbError::Config(format!("quiescent spill task failed: {error}")))??;

    let Some(next_total) = spilled_bytes else {
        return Ok(false);
    };
    *total_temp_bytes = next_total;
    run_paths.push(path);
    Ok(true)
}

#[allow(
    clippy::too_many_arguments,
    reason = "staging binds db, scope, operation, record, definition, bounds, limits, and tuning"
)]
async fn stage_quiescent_source(
    db: &Db,
    scope: DataScope,
    operation: &IndexOperationRecord,
    record: &crate::index_lifecycle::IndexRecordV2,
    definition: &ValidatedTextIndexDefinition,
    progress: &SourceScanProgress,
    limits: SearchIndexBatchLimits,
    document_limits: ActiveTextMutationLimits,
    scan_tuning: IndexLifecycleScanTuning,
    max_temp_bytes: u64,
) -> Result<Option<QuiescentTextBuild>> {
    let snap_0 = db.snapshot()?;
    let boundary_seq = snap_0.seq();
    if !generation_is_clean_and_quiescent(&snap_0, scope, operation).await? {
        return Ok(None);
    }
    let upper = upper_id(scope, definition.element_kind(), progress)?;
    let layout = label_layout(snap_0.as_ref()).await?;
    let members = label_members(
        snap_0.as_ref(),
        layout,
        definition.element_kind(),
        definition.label().as_str(),
        scope,
    )
    .await?;
    drop(snap_0);

    let member_ids: Vec<u64> = members.iter().take_while(|&id| id <= upper).collect();
    drop(members);

    let sort_buffer_cap = QUIESCENT_SORT_BUFFER_BYTES.min(limits.max_input_bytes().get());
    let mut buffer = Vec::<StagedDocument>::new();
    let mut buffer_bytes = 0_u64;
    let mut tempdir = None::<TempDir>;
    let mut run_paths = Vec::<PathBuf>::new();
    let mut total_temp_bytes = 0_u64;
    let mut indexed_entities = 0_u64;
    let mut not_indexed = VecDeque::<(u64, u64)>::new();
    let mut total_source_bytes_read = 0_u64;
    let mut scratch = property::view::Scratch::new();
    let mut member_offset = 0_usize;
    let mut exhausted = false;

    while !exhausted && member_offset < member_ids.len() {
        let end = (member_offset + QUIESCENT_READ_RUN_IDS).min(member_ids.len());
        let taken = member_ids[member_offset..end].to_vec();
        let more_ids = end < member_ids.len();

        let run_snap = db.snapshot()?;
        if run_snap.seq() != boundary_seq {
            return Ok(None);
        }
        let mut source = LabelSource::over(
            run_snap.as_ref(),
            scope,
            definition.element_kind(),
            taken,
            more_ids,
            ReadBounds::of_step(limits),
            scan_tuning,
        )
        .await?;

        let mut paused_at = None;
        loop {
            let row = match source.next().await? {
                LabelRead::Row(row) => row,
                LabelRead::Exhausted => {
                    exhausted = true;
                    break;
                }
                LabelRead::Paused(cursor) => {
                    paused_at = Some(cursor);
                    break;
                }
            };
            let graph_input_bytes = row.key.len().saturating_add(row.value.len()) as u64;
            total_source_bytes_read = total_source_bytes_read.saturating_add(graph_input_bytes);
            if graph_input_bytes > limits.max_input_bytes().get() {
                return Ok(None);
            }
            let Ok(properties) = decode_source(definition, &row.value, &mut scratch) else {
                return Ok(None);
            };
            let Ok(projection) = super::super::projection::project(definition, &properties) else {
                return Ok(None);
            };
            let (partition, text) = match projection {
                super::super::projection::TextSourceProjection::NotIndexed => {
                    not_indexed.push_back((row.entity_id.get(), graph_input_bytes));
                    continue;
                }
                super::super::projection::TextSourceProjection::Indexed { partition, text } => {
                    (partition, text)
                }
            };
            let entity = IndexEntity {
                kind: definition.element_kind(),
                id: row.entity_id,
            };
            let analyzed = match super::super::active_batch::admit_document_for_indexing(
                scope,
                record,
                definition,
                entity,
                &partition,
                &text,
                document_limits,
            ) {
                Ok(analyzed) => analyzed,
                Err(HelixDbError::ActiveTextMutationLimitExceeded { .. }) => return Ok(None),
                Err(error) => return Err(error),
            };
            let doc = StagedDocument {
                partition_fingerprint: partition.fingerprint(),
                entity,
                partition,
                analyzed,
                graph_input_bytes,
            };
            buffer_bytes = buffer_bytes.saturating_add(doc.estimated_memory_bytes());
            buffer.push(doc);
            indexed_entities = indexed_entities.saturating_add(1);

            if buffer_bytes >= sort_buffer_cap {
                if !spill_sorted_run(
                    &mut tempdir,
                    &mut run_paths,
                    &mut total_temp_bytes,
                    max_temp_bytes,
                    &mut buffer,
                )
                .await?
                {
                    return Ok(None);
                }
                buffer_bytes = 0;
            }
        }
        drop(source);
        drop(run_snap);

        if let Some(paused) = paused_at {
            let paused_id = cursor_id(scope, definition.element_kind(), paused.as_bytes())?;
            member_offset = member_ids.partition_point(|&id| id <= paused_id);
        } else {
            member_offset = end;
        }
    }

    if db.snapshot()?.seq() != boundary_seq {
        return Ok(None);
    }
    if indexed_entities == 0 {
        return Ok(None);
    }

    let runs = if let Some(dir) = tempdir {
        if !buffer.is_empty() {
            let mut dir_opt = Some(dir);
            if !spill_sorted_run(
                &mut dir_opt,
                &mut run_paths,
                &mut total_temp_bytes,
                max_temp_bytes,
                &mut buffer,
            )
            .await?
            {
                return Ok(None);
            }
            QuiescentRunStore::Spilled {
                _tempdir: dir_opt.expect("tempdir remains present"),
                run_paths,
            }
        } else {
            QuiescentRunStore::Spilled {
                _tempdir: dir,
                run_paths,
            }
        }
    } else {
        let buffer = tokio::task::spawn_blocking(move || {
            buffer.sort_unstable_by_key(StagedDocument::sort_key);
            buffer
        })
        .await
        .map_err(|error| HelixDbError::Config(format!("quiescent sort task failed: {error}")))?;
        QuiescentRunStore::InMemory(Arc::new(buffer))
    };

    let reader = runs.open_reader()?;
    Ok(Some(QuiescentTextBuild {
        last_committed_seq: boundary_seq,
        expected_revision: operation.operation_revision(),
        source_bytes_read_pending: total_source_bytes_read,
        not_indexed,
        runs,
        phase: QuiescentPhase::SourceWrite {
            reader,
            open_partition: None,
            expected_cursor: None,
        },
    }))
}

fn corpus_row_bytes(
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    partition: &TextPartition,
    document_count: u64,
    total_token_count: u64,
) -> Result<(Bytes, Bytes)> {
    let key = corpus_key(scope, index_id, generation, partition);
    let value = encode_corpus_statistics(
        &work::TextCorpusStatisticsValue::try_new(
            index_id,
            generation,
            partition.clone(),
            document_count,
            total_token_count,
        )
        .map_err(work_error)?,
    );
    Ok((key, value))
}

fn term_row_bytes(
    scope: DataScope,
    index_id: IndexId,
    generation: IndexGenerationId,
    partition: &TextPartition,
    term: &Bytes,
    document_frequency: u64,
) -> Result<(Bytes, Bytes)> {
    let key = term_key(scope, index_id, generation, partition, term);
    let value = encode_term_statistics(
        &work::TextTermStatisticsValue::try_new(
            index_id,
            generation,
            partition.clone(),
            term.clone(),
            document_frequency,
        )
        .map_err(work_error)?,
    );
    Ok((key, value))
}

fn flush_partition_stats_writes(
    scope: DataScope,
    operation: &IndexOperationRecord,
    stats: &OpenPartitionStats,
    touched_terms: &mut BTreeSet<Bytes>,
    writes: &mut Vec<PreparedTextWrite>,
) -> Result<()> {
    let (ckey, cval) = corpus_row_bytes(
        scope,
        operation.index_id(),
        operation.generation(),
        &stats.partition,
        stats.document_count,
        stats.total_token_count,
    )?;
    writes.push(PreparedTextWrite {
        key: ckey,
        value: Some(cval),
    });
    for term in std::mem::take(touched_terms) {
        let Some(&freq) = stats.term_counts.get(&term) else {
            return Err(corruption(
                "touched quiescent term missing from open partition",
            ));
        };
        let (tkey, tval) = term_row_bytes(
            scope,
            operation.index_id(),
            operation.generation(),
            &stats.partition,
            &term,
            freq,
        )?;
        writes.push(PreparedTextWrite {
            key: tkey,
            value: Some(tval),
        });
    }
    Ok(())
}

#[allow(
    clippy::too_many_arguments,
    reason = "quiescent source step binds db, registry, runtime, scope, operation, progress, limits, and tuning"
)]
pub(super) async fn prepare_quiescent_source_step(
    db: &Db,
    registry: &QuiescentBuildRegistry,
    runtime: &TextStorageRuntime,
    scope: DataScope,
    operation: &IndexOperationRecord,
    progress: &SourceScanProgress,
    limits: SearchIndexBatchLimits,
    document_limits: ActiveTextMutationLimits,
    scan_tuning: IndexLifecycleScanTuning,
) -> Result<Option<PreparedQuiescentSourceStep>> {
    let key = QuiescentGenerationKey::new(scope, operation);
    let snapshot = db.begin(slatedb::IsolationLevel::Snapshot)?;
    let record = load_operation_index(&snapshot, scope, operation).await?;
    drop(snapshot);
    let ValidatedDynamicIndexDefinition::Text(definition) = record.definition() else {
        return Ok(None);
    };

    let (mut build, expected_before_seq) = match registry.take(key) {
        Some(existing) => {
            let Some(seq) = existing.verify_continuation(db, operation)? else {
                return Ok(None);
            };
            (existing, seq)
        }
        None => {
            if progress.cursor.is_some() || progress.counters != OperationCounters::default() {
                return Ok(None);
            }
            let Some(fresh) = stage_quiescent_source(
                db,
                scope,
                operation,
                &record,
                definition,
                progress,
                limits,
                document_limits,
                scan_tuning,
                runtime.compaction_limits.max_temporary_disk_bytes().get(),
            )
            .await?
            else {
                return Ok(None);
            };
            let seq = fresh.last_committed_seq;
            (fresh, seq)
        }
    };

    let QuiescentPhase::SourceWrite {
        mut reader,
        mut open_partition,
        expected_cursor,
    } = build.phase
    else {
        return Ok(None);
    };
    if progress.cursor != expected_cursor {
        return Ok(None);
    }

    let unpartitioned = definition.tenant_property().is_none();
    let mut batch_entities = 0_usize;
    let mut batch_input_bytes = 0_u64;
    let mut batch_output_operations = 0_u64;
    let mut batch_output_bytes = 0_u64;
    let mut writes = Vec::new();
    let mut touched_terms = BTreeSet::<Bytes>::new();
    let mut open_partition_touched_in_step = false;
    let mut last_cursor_id = None::<u64>;
    let mut last_not_indexed_id = None::<u64>;

    'admit: while batch_entities < limits.max_entities().get() {
        let Some(peeked) = reader.peek()? else {
            break;
        };
        if unpartitioned {
            let next_indexed_id = peeked.entity.id.get();
            while let Some(&(id, graph_input_bytes)) = build.not_indexed.front() {
                if id >= next_indexed_id {
                    break;
                }
                if batch_entities >= limits.max_entities().get()
                    || (batch_entities > 0
                        && batch_input_bytes.saturating_add(graph_input_bytes)
                            > limits.max_input_bytes().get())
                {
                    break 'admit;
                }
                build.not_indexed.pop_front();
                batch_entities = batch_entities
                    .checked_add(1)
                    .ok_or_else(|| corruption("quiescent source batch entity count overflowed"))?;
                batch_input_bytes = batch_input_bytes.saturating_add(graph_input_bytes);
                last_cursor_id = Some(id);
                last_not_indexed_id = Some(id);
            }
        }
        let switching_partition = open_partition
            .as_ref()
            .is_some_and(|open| open.fingerprint != peeked.partition_fingerprint);
        let starting_partition_in_step =
            switching_partition || open_partition.is_none() || !open_partition_touched_in_step;

        let state_key = scoped_index_key(
            scope,
            ScopedKey::TextEntityState(TextEntityStateKey {
                root: TextManifestRootKey {
                    index_id: operation.index_id(),
                    generation: operation.generation(),
                    partition: peeked.partition_fingerprint,
                },
                entity: peeked.entity,
            }),
        );
        let state_value = encode_text_entity_state(&TextEntityStateValue {
            index_id: operation.index_id(),
            generation: operation.generation(),
            partition: peeked.partition.clone(),
            entity_kind: peeked.entity.kind,
            entity_id: peeked.entity.id,
            logical_version: TextLogicalVersion::initial(),
            live: true,
        });
        let applied_key = scoped_index_key(
            scope,
            ScopedKey::AppliedState(IndexEntityStateKey {
                index_id: operation.index_id(),
                generation: operation.generation(),
                entity: peeked.entity,
            }),
        );
        let applied_value = encode_applied_state(&AppliedEntityStateValue {
            index_id: operation.index_id(),
            generation: operation.generation(),
            entity_kind: peeked.entity.kind,
            entity_id: peeked.entity.id,
            state: AppliedFamilyState::Text(Some((
                peeked.partition.clone(),
                TextLogicalVersion::initial(),
            ))),
        });
        let contribution = super::super::statistics::present_contribution_from_analysis(
            definition.analyzer(),
            peeked.partition.clone(),
            peeked.analyzed.statistics(),
        )?;
        let mkey = marker_key(
            scope,
            operation.index_id(),
            operation.generation(),
            peeked.entity,
        );
        let mval = encode_statistics_entity(&work::TextStatisticsEntityValue {
            index_id: operation.index_id(),
            generation: operation.generation(),
            entity_kind: peeked.entity.kind,
            entity_id: peeked.entity.id,
            contribution,
        });

        let mut delta_ops = 3_u64;
        let mut delta_bytes = (state_key.len()
            + state_value.len()
            + applied_key.len()
            + applied_value.len()
            + mkey.len()
            + mval.len()) as u64;

        if starting_partition_in_step {
            let (ckey, cval) = corpus_row_bytes(
                scope,
                operation.index_id(),
                operation.generation(),
                &peeked.partition,
                1,
                peeked.analyzed.statistics().token_count,
            )?;
            delta_ops = delta_ops.saturating_add(1);
            delta_bytes = delta_bytes.saturating_add((ckey.len() + cval.len()) as u64);
        }

        let unique_terms = &peeked.analyzed.statistics().unique_terms;
        let mut new_terms_for_step = Vec::new();
        for term in unique_terms {
            let already_touched = !switching_partition && touched_terms.contains(term);
            if !already_touched {
                let (tkey, tval) = term_row_bytes(
                    scope,
                    operation.index_id(),
                    operation.generation(),
                    &peeked.partition,
                    term,
                    1,
                )?;
                delta_ops = delta_ops.saturating_add(1);
                delta_bytes = delta_bytes.saturating_add((tkey.len() + tval.len()) as u64);
                new_terms_for_step.push(term.clone());
            }
        }

        let next_input_bytes = batch_input_bytes.saturating_add(peeked.graph_input_bytes);
        let next_output_ops = batch_output_operations.saturating_add(delta_ops);
        let next_output_bytes = batch_output_bytes.saturating_add(delta_bytes);
        if next_input_bytes > limits.max_input_bytes().get()
            || next_output_ops > limits.max_output_operations().get()
            || next_output_bytes > limits.max_output_bytes().get()
        {
            if batch_entities == 0 {
                return Ok(None);
            }
            break;
        }

        let Some(doc) = reader.next()? else {
            break;
        };
        if switching_partition {
            if let Some(prev) = open_partition.take()
                && open_partition_touched_in_step
            {
                flush_partition_stats_writes(
                    scope,
                    operation,
                    &prev,
                    &mut touched_terms,
                    &mut writes,
                )?;
            }
            open_partition = Some(OpenPartitionStats::new(
                doc.partition.clone(),
                doc.partition_fingerprint,
            ));
        } else if open_partition.is_none() {
            open_partition = Some(OpenPartitionStats::new(
                doc.partition.clone(),
                doc.partition_fingerprint,
            ));
        }

        let active = open_partition
            .as_mut()
            .expect("open partition initialized before admitting document");
        active.add_document(
            doc.analyzed.statistics().token_count,
            &doc.analyzed.statistics().unique_terms,
        )?;
        for term in new_terms_for_step {
            touched_terms.insert(term);
        }
        open_partition_touched_in_step = true;

        writes.push(PreparedTextWrite {
            key: state_key,
            value: Some(state_value),
        });
        writes.push(PreparedTextWrite {
            key: applied_key,
            value: Some(applied_value),
        });
        writes.push(PreparedTextWrite {
            key: mkey,
            value: Some(mval),
        });

        last_cursor_id = Some(doc.entity.id.get());
        batch_entities = batch_entities
            .checked_add(1)
            .ok_or_else(|| corruption("quiescent source batch entity count overflowed"))?;
        batch_input_bytes = next_input_bytes;
        batch_output_operations = next_output_ops;
        batch_output_bytes = next_output_bytes;
    }

    let reader_exhausted = reader.is_exhausted()?;
    if open_partition_touched_in_step && let Some(active) = open_partition.as_ref() {
        flush_partition_stats_writes(scope, operation, active, &mut touched_terms, &mut writes)?;
    }

    if reader_exhausted {
        while batch_entities < limits.max_entities().get()
            && let Some(&(id, graph_input_bytes)) = build.not_indexed.front()
        {
            if batch_entities > 0
                && batch_input_bytes.saturating_add(graph_input_bytes)
                    > limits.max_input_bytes().get()
            {
                break;
            }
            build.not_indexed.pop_front();
            batch_entities = batch_entities
                .checked_add(1)
                .ok_or_else(|| corruption("quiescent source batch entity count overflowed"))?;
            batch_input_bytes = batch_input_bytes.saturating_add(graph_input_bytes);
            last_cursor_id = Some(id);
            last_not_indexed_id = Some(id);
        }
    }

    if batch_entities == 0 {
        return Ok(None);
    }

    let exhausted = reader_exhausted && build.not_indexed.is_empty();

    let total_entities = checked_add(
        progress.counters.entities,
        u64::try_from(batch_entities).unwrap_or(u64::MAX),
        "quiescent cumulative scanned entities",
    )?;
    let total_input_bytes = checked_add(
        progress.counters.input_bytes,
        batch_input_bytes,
        "quiescent cumulative input bytes",
    )?;
    let counters = OperationCounters {
        entities: total_entities,
        input_bytes: total_input_bytes,
        output_operations: checked_add(
            progress.counters.output_operations,
            batch_output_operations,
            "quiescent cumulative output operations",
        )?,
        output_bytes: checked_add(
            progress.counters.output_bytes,
            batch_output_bytes,
            "quiescent cumulative output bytes",
        )?,
    };

    let source_bytes_read = build.source_bytes_read_pending;
    build.source_bytes_read_pending = 0;

    let (result, next_build) = if exhausted {
        let next_stage =
            TextBuildStage::ScanPartitions(initial_partition_scan(operation, scope, counters)?);
        let partition_reader = build.runs.open_reader()?;
        build.phase = QuiescentPhase::PartitionUpload {
            reader: partition_reader,
            expected_cursor: None,
            created_root_for: None,
        };
        (progressed_build(next_stage), Some(build))
    } else {
        let advanced_id = if unpartitioned {
            last_cursor_id
        } else if reader_exhausted {
            last_not_indexed_id
        } else {
            None
        };
        let next_cursor = if let Some(id) = advanced_id {
            Some(
                IndexCursor::try_new(source_key(scope, definition.element_kind(), id))
                    .map_err(operation_error)?,
            )
        } else if unpartitioned || reader_exhausted {
            progress.cursor.clone()
        } else {
            None
        };
        let next_stage = TextBuildStage::ScanSource(SourceScanProgress {
            inclusive_upper_bound: progress.inclusive_upper_bound.clone(),
            cursor: next_cursor.clone(),
            counters,
        });
        let retain_build = open_partition
            .as_ref()
            .is_none_or(|open| open.retained_bytes <= QUIESCENT_OPEN_PARTITION_STATS_BYTES);
        let next_build = if retain_build {
            build.phase = QuiescentPhase::SourceWrite {
                reader,
                open_partition,
                expected_cursor: next_cursor,
            };
            Some(build)
        } else {
            None
        };
        (progressed_build(next_stage), next_build)
    };

    Ok(Some(PreparedQuiescentSourceStep {
        source_operation: operation.clone(),
        expected_before_seq,
        writes,
        result,
        source_bytes_read,
        registry: registry.clone(),
        key,
        next_build,
    }))
}

#[allow(
    clippy::too_many_arguments,
    reason = "quiescent partition step binds db, registry, runtime, scope, operation, progress, and limits"
)]
pub(super) async fn prepare_quiescent_partition_step(
    db: &Db,
    registry: &QuiescentBuildRegistry,
    runtime: &TextStorageRuntime,
    scope: DataScope,
    operation: &IndexOperationRecord,
    progress: &SourceScanProgress,
    limits: SearchIndexBatchLimits,
) -> Result<Option<PreparedQuiescentPartitionUpload>> {
    let key = QuiescentGenerationKey::new(scope, operation);
    let Some(mut build) = registry.take(key) else {
        return Ok(None);
    };
    let Some(expected_before_seq) = build.verify_continuation(db, operation)? else {
        return Ok(None);
    };
    let expected_upper =
        initial_partition_scan(operation, scope, progress.counters)?.inclusive_upper_bound;
    if progress.inclusive_upper_bound != expected_upper {
        return Err(corruption(
            "text partition scan does not retain its exact maximal generation key",
        ));
    }

    let snapshot = db.begin(slatedb::IsolationLevel::Snapshot)?;
    let record = load_operation_index(&snapshot, scope, operation).await?;
    drop(snapshot);
    let ValidatedDynamicIndexDefinition::Text(definition) = record.definition() else {
        return Ok(None);
    };

    let QuiescentPhase::PartitionUpload {
        mut reader,
        expected_cursor,
        created_root_for,
    } = build.phase
    else {
        return Ok(None);
    };
    if progress.cursor != expected_cursor {
        return Ok(None);
    }

    let Some(first_partition) = reader.peek()?.map(|doc| doc.partition.clone()) else {
        return Ok(None);
    };
    let first_fingerprint = first_partition.fingerprint();
    if created_root_for != Some(first_fingerprint) {
        let root_key = scoped_index_key(
            scope,
            ScopedKey::TextManifestRoot(TextManifestRootKey {
                index_id: operation.index_id(),
                generation: operation.generation(),
                partition: first_fingerprint,
            }),
        );
        let root_value = encode_manifest_root(&work::TextManifestRootValue::empty(
            operation.index_id(),
            operation.generation(),
            first_partition,
        ));
        let root_bytes =
            u64::try_from(root_key.len().saturating_add(root_value.len())).unwrap_or(u64::MAX);
        if root_bytes > limits.max_output_bytes().get() {
            return Ok(None);
        }
        let counters = OperationCounters {
            entities: progress.counters.entities,
            input_bytes: checked_add(
                progress.counters.input_bytes,
                u64::try_from(root_key.len()).unwrap_or(u64::MAX),
                "quiescent empty-root input bytes",
            )?,
            output_operations: checked_add(
                progress.counters.output_operations,
                1,
                "quiescent empty-root output operations",
            )?,
            output_bytes: checked_add(
                progress.counters.output_bytes,
                root_bytes,
                "quiescent empty-root output bytes",
            )?,
        };
        let next_stage = TextBuildStage::ScanPartitions(SourceScanProgress {
            inclusive_upper_bound: progress.inclusive_upper_bound.clone(),
            cursor: progress.cursor.clone(),
            counters,
        });
        build.phase = QuiescentPhase::PartitionUpload {
            reader,
            expected_cursor: progress.cursor.clone(),
            created_root_for: Some(first_fingerprint),
        };
        return Ok(Some(PreparedQuiescentPartitionUpload {
            source_operation: operation.clone(),
            expected_before_seq,
            progress: IndexOperationProgress::TextBuild(TextBuildProgress::Constructing(
                next_stage,
            )),
            artifact: None,
            lifecycle_writes: vec![PreparedTextWrite {
                key: root_key,
                value: Some(root_value),
            }],
            uploaded_bytes: 0,
            registry: registry.clone(),
            key,
            next_build: Some(build),
        }));
    }

    let artifact_row_bytes = build_artifact_row_bytes(scope, operation, &first_partition)?;
    if artifact_row_bytes > limits.max_output_bytes().get() {
        return Ok(None);
    }

    let mut documents = Vec::<AnalyzedTextDocumentInput>::new();
    let mut batch_entities = 0_usize;
    let mut batch_input_bytes = 0_u64;
    let mut batch_memory_bytes = 0_u64;
    let mut completed_cursor = None::<IndexCursor>;

    while batch_entities < limits.max_entities().get() {
        let Some(peeked) = reader.peek()? else {
            break;
        };
        if peeked.partition_fingerprint != first_fingerprint {
            break;
        }
        if peeked.partition != first_partition {
            return Err(corruption(
                "text partition fingerprint collision would merge canonical tenants",
            ));
        }
        let doc_input_bytes = peeked.graph_input_bytes.saturating_add(128);
        let doc_memory_bytes = peeked.estimated_memory_bytes();
        let next_input_bytes = batch_input_bytes.saturating_add(doc_input_bytes);
        let next_memory_bytes = batch_memory_bytes.saturating_add(doc_memory_bytes);
        if next_input_bytes > limits.max_input_bytes().get()
            || next_memory_bytes > limits.max_input_bytes().get()
        {
            if batch_entities == 0 {
                return Ok(None);
            }
            break;
        }
        let Some(doc) = reader.next()? else {
            break;
        };
        let state_key = scoped_index_key(
            scope,
            ScopedKey::TextEntityState(TextEntityStateKey {
                root: TextManifestRootKey {
                    index_id: operation.index_id(),
                    generation: operation.generation(),
                    partition: first_fingerprint,
                },
                entity: doc.entity,
            }),
        );
        completed_cursor = Some(IndexCursor::try_new(state_key).map_err(operation_error)?);
        documents.push(AnalyzedTextDocumentInput {
            entity_id: doc.entity.id.get(),
            logical_version: TextLogicalVersion::initial().get(),
            analyzed: doc.analyzed,
        });
        batch_entities = batch_entities
            .checked_add(1)
            .ok_or_else(|| corruption("quiescent partition batch entity count overflowed"))?;
        batch_input_bytes = next_input_bytes;
        batch_memory_bytes = next_memory_bytes;
    }

    let Some(completed_cursor) = completed_cursor else {
        return Ok(None);
    };

    let runtime_definition = definition.to_runtime();
    let unpublished = crate::index_lifecycle::background::run(
        crate::index_lifecycle::background::Work::Build,
        move || {
            crate::search::text::build_analyzed_documents_as_split(&runtime_definition, documents)
        },
    )
    .await??
    .ok_or_else(|| corruption("non-empty quiescent text build batch produced no split"))?;
    let (payload, runtime_split, pruning) = unpublished.into_parts();
    let payload_bytes = u64::try_from(payload.len()).unwrap_or(u64::MAX);
    if payload_bytes > limits.max_output_bytes().get() {
        return Ok(None);
    }
    let split = work::SplitRef::try_new(
        work::BlobRef::new(runtime_split.blob.sha256, runtime_split.blob.size_bytes),
        runtime_split.footer_offset,
        runtime_split.footer_len,
        runtime_split.hotcache_len,
        runtime_split.total_size_bytes,
        pruning,
    )
    .map_err(work_error)?;

    let Ok(artifact_ordinal) = u32::try_from(progress.counters.output_operations) else {
        return Ok(None);
    };
    let (artifact_key, artifact_value) =
        build_artifact_row(scope, operation, &first_partition, artifact_ordinal, split);
    let actual_artifact_bytes =
        u64::try_from(artifact_key.len().saturating_add(artifact_value.len())).unwrap_or(u64::MAX);
    let completed_counters = OperationCounters {
        entities: progress.counters.entities,
        input_bytes: checked_add(
            progress.counters.input_bytes,
            batch_input_bytes,
            "quiescent partition input bytes",
        )?,
        output_operations: checked_add(
            progress.counters.output_operations,
            1,
            "quiescent partition output operations",
        )?,
        output_bytes: checked_add(
            progress.counters.output_bytes,
            actual_artifact_bytes,
            "quiescent partition output bytes",
        )?,
    };

    let uploaded =
        crate::search::text::upload_blob(&runtime.object_store, &runtime.db_path, &payload).await?;
    if uploaded.sha256 != *split.blob().hash() || uploaded.size_bytes != split.blob().size() {
        return Err(corruption(
            "text split upload returned metadata for different content",
        ));
    }

    let exhausted = reader.is_exhausted()?;
    let next_stage = TextBuildStage::ScanPartitions(SourceScanProgress {
        inclusive_upper_bound: progress.inclusive_upper_bound.clone(),
        cursor: Some(completed_cursor.clone()),
        counters: completed_counters,
    });
    let next_build = if exhausted {
        None
    } else {
        build.phase = QuiescentPhase::PartitionUpload {
            reader,
            expected_cursor: Some(completed_cursor),
            created_root_for,
        };
        Some(build)
    };
    let next_progress =
        IndexOperationProgress::TextBuild(TextBuildProgress::Constructing(next_stage));

    Ok(Some(PreparedQuiescentPartitionUpload {
        source_operation: operation.clone(),
        expected_before_seq,
        progress: next_progress,
        artifact: Some((artifact_key, artifact_value)),
        lifecycle_writes: Vec::new(),
        uploaded_bytes: payload_bytes,
        registry: registry.clone(),
        key,
        next_build,
    }))
}
