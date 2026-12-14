//! Exact transactional corpus, term, and entity accounting for text generations.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use bytes::Bytes;
use sha2::{Digest, Sha256};
use slatedb::{DbReadOps, DbTransaction};

use crate::config::TextAnalyzerKind;
use crate::encoding::v2::keys as index_keys;
use crate::encoding::v2::keys::scope::DataScope;
use crate::encoding::v2::keys::ManagedIndexKey;
use crate::encoding::v2::values as index_values;
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::{self, work};
use crate::transaction::Mutation;

/// Stable-view statistics for one analyzed OR-term query.
#[derive(Debug, Clone)]
pub(crate) enum LoadedTextQueryStatistics {
    /// The analyzer emitted no Tantivy-accepted query terms.
    EmptyQuery,
    /// The partition has no live documents.
    EmptyCorpus,
    /// Complete totals and every requested document frequency.
    Ready(TextBm25Statistics),
}

/// Immutable provider shared by every split and page in one request.
#[derive(Debug, Clone)]
pub(crate) struct TextBm25Statistics {
    total_document_count: u64,
    total_token_count: u64,
    document_frequencies: BTreeMap<Bytes, u64>,
}

#[cfg(any(test, feature = "bench-internals"))]
impl TextBm25Statistics {
    /// Constructs exact corpus statistics for fixtures: the production FTS
    /// benchmark and unit tests.
    pub(crate) fn for_benchmark(
        total_document_count: u64,
        total_token_count: u64,
        document_frequencies: BTreeMap<Bytes, u64>,
    ) -> Self {
        assert!(
            document_frequencies
                .values()
                .all(|frequency| *frequency <= total_document_count),
            "benchmark document frequencies cannot exceed the corpus"
        );
        Self {
            total_document_count,
            total_token_count,
            document_frequencies,
        }
    }
}

impl tantivy::query::Bm25StatisticsProvider for TextBm25Statistics {
    fn total_num_tokens(&self, _field: tantivy::schema::Field) -> tantivy::Result<u64> {
        Ok(self.total_token_count)
    }

    fn total_num_docs(&self) -> tantivy::Result<u64> {
        Ok(self.total_document_count)
    }

    fn doc_freq(&self, term: &tantivy::Term) -> tantivy::Result<u64> {
        Ok(self
            .document_frequencies
            .get(term.serialized_value_bytes())
            .copied()
            .unwrap_or(0))
    }
}

/// Loads query terms and all matching statistics exactly once from a stable view.
pub(crate) async fn load_query_statistics(
    reader: &(impl DbReadOps + Send + Sync),
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    partition: &work::TextPartition,
    analyzer: TextAnalyzerKind,
    query: &str,
) -> Result<LoadedTextQueryStatistics> {
    let analyzed = crate::search::text::analyze_text(analyzer, query);
    if analyzed.unique_terms.is_empty() {
        return Ok(LoadedTextQueryStatistics::EmptyQuery);
    }
    let corpus_key = corpus_key(scope, index_id, generation, partition);
    let Some(corpus_bytes) = reader.get(corpus_key).await? else {
        return Ok(LoadedTextQueryStatistics::EmptyCorpus);
    };
    let corpus = decode_corpus(&corpus_bytes)?;
    validate_corpus_owner(&corpus, index_id, generation, partition)?;
    if corpus.document_count == 0 {
        return Ok(LoadedTextQueryStatistics::EmptyCorpus);
    }
    let mut document_frequencies = BTreeMap::new();
    for term in analyzed.unique_terms {
        let key = term_key(scope, index_id, generation, partition, &term);
        let document_frequency = match reader.get(key).await? {
            Some(value) => {
                let statistics = decode_term(&value)?;
                validate_term_owner(&statistics, index_id, generation, partition, &term)?;
                if statistics.document_frequency > corpus.document_count {
                    return Err(corruption(
                        "text term document frequency exceeds corpus document count",
                    ));
                }
                statistics.document_frequency
            }
            None => 0,
        };
        document_frequencies.insert(term, document_frequency);
    }
    Ok(LoadedTextQueryStatistics::Ready(TextBm25Statistics {
        total_document_count: corpus.document_count,
        total_token_count: corpus.total_token_count,
        document_frequencies,
    }))
}

/// Loads query statistics adjusted for selected pending entities.
///
/// Every selected entity's physical contribution in `partition` (read from
/// its indexed-entity statistics marker through `reader`) is removed, and the
/// analysis of its latest pending document in `partition`, if any, is added.
/// Documents that do not match the query still change corpus totals, so BM25
/// scores for physical and pending documents share one consistent corpus.
#[allow(
    clippy::too_many_arguments,
    reason = "the overlay binds one exact view, generation, partition, analyzer, query, and selection"
)]
pub(crate) async fn load_overlaid_query_statistics(
    reader: &(impl DbReadOps + Send + Sync),
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    partition: &work::TextPartition,
    analyzer: TextAnalyzerKind,
    query: &str,
    pending: &[(
        index_keys::IndexEntity,
        Option<&crate::search::text::AnalyzedText>,
    )],
) -> Result<LoadedTextQueryStatistics> {
    let analyzed = crate::search::text::analyze_text(analyzer, query);
    if analyzed.unique_terms.is_empty() {
        return Ok(LoadedTextQueryStatistics::EmptyQuery);
    }
    let (mut documents, mut tokens, mut frequencies) = match load_query_statistics(
        reader, scope, index_id, generation, partition, analyzer, query,
    )
    .await?
    {
        LoadedTextQueryStatistics::Ready(statistics) => (
            statistics.total_document_count,
            statistics.total_token_count,
            statistics.document_frequencies,
        ),
        LoadedTextQueryStatistics::EmptyCorpus | LoadedTextQueryStatistics::EmptyQuery => (
            0,
            0,
            analyzed
                .unique_terms
                .iter()
                .map(|term| (term.clone(), 0))
                .collect(),
        ),
    };
    // A zero-document corpus row may still hold residual term rows; restart
    // from exact zero so pending documents alone define an empty corpus.
    if documents == 0 {
        tokens = 0;
        frequencies
            .values_mut()
            .for_each(|frequency| *frequency = 0);
    }
    const MARKER_BATCH: usize = 256;
    for chunk in pending.chunks(MARKER_BATCH) {
        let keys = chunk
            .iter()
            .map(|(entity, _)| {
                scoped_key(
                    scope,
                    index_keys::ScopedKey::TextStatisticsEntity(
                        index_keys::TextStatisticsEntityKey {
                            index_id,
                            generation,
                            entity: *entity,
                        },
                    ),
                )
            })
            .collect::<Vec<_>>();
        let markers = reader.multi_get(&keys).await?;
        for ((entity, added), marker) in chunk.iter().zip(markers) {
            if let Some(marker) = marker {
                let marker = index_values::decode_statistics_entity(&marker)?;
                if marker.index_id != index_id
                    || marker.generation != generation
                    || marker.entity_kind != entity.kind
                    || marker.entity_id != entity.id
                {
                    return Err(corruption(
                        "text statistics entity key/value ownership mismatch",
                    ));
                }
                if let work::TextStatisticsContribution::Present {
                    partition: accounted,
                    token_count,
                    terms,
                    ..
                } = &marker.contribution
                    && accounted == partition
                {
                    documents = documents.checked_sub(1).ok_or_else(|| {
                        corruption("pending text overlay removed an unaccounted document")
                    })?;
                    tokens = tokens.checked_sub(*token_count).ok_or_else(|| {
                        corruption("pending text overlay removed unaccounted tokens")
                    })?;
                    for (term, frequency) in &mut frequencies {
                        if terms.binary_search(term).is_ok() {
                            *frequency = frequency.checked_sub(1).ok_or_else(|| {
                                corruption("pending text overlay removed an unaccounted term")
                            })?;
                        }
                    }
                }
            }
            let Some(added) = added else {
                continue;
            };
            documents = documents.saturating_add(1);
            tokens = tokens.saturating_add(added.token_count);
            for (term, frequency) in &mut frequencies {
                if added.unique_terms.binary_search(term).is_ok() {
                    *frequency = frequency.saturating_add(1);
                }
            }
        }
    }
    if documents == 0 {
        return Ok(LoadedTextQueryStatistics::EmptyCorpus);
    }
    Ok(LoadedTextQueryStatistics::Ready(TextBm25Statistics {
        total_document_count: documents,
        total_token_count: tokens,
        document_frequencies: frequencies,
    }))
}

/// Canonical contribution produced by one validated source document.
pub(crate) fn present_contribution(
    analyzer: TextAnalyzerKind,
    partition: work::TextPartition,
    text: &str,
) -> Result<work::TextStatisticsContribution> {
    let analyzed = crate::search::text::analyze_text(analyzer, text);
    present_contribution_from_analysis(analyzer, partition, &analyzed)
}

/// Constructs a contribution from the exact token stream retained for indexing.
pub(crate) fn present_contribution_from_analysis(
    analyzer: TextAnalyzerKind,
    partition: work::TextPartition,
    analyzed: &crate::search::text::AnalyzedText,
) -> Result<work::TextStatisticsContribution> {
    let mut fingerprint = Sha256::new();
    fingerprint.update(b"helix-text-statistics-contribution-v1");
    fingerprint.update(analyzer.as_str().as_bytes());
    let partition_bytes = partition.canonical_bytes();
    fingerprint.update(
        u64::try_from(partition_bytes.len())
            .expect("bounded partition length fits u64")
            .to_be_bytes(),
    );
    fingerprint.update(&partition_bytes);
    fingerprint.update(analyzed.token_count.to_be_bytes());
    fingerprint.update(
        u64::try_from(analyzed.unique_terms.len())
            .expect("resident term count fits u64")
            .to_be_bytes(),
    );
    for term in &analyzed.unique_terms {
        fingerprint.update(
            u64::try_from(term.len())
                .expect("bounded term length fits u64")
                .to_be_bytes(),
        );
        fingerprint.update(term);
    }
    work::TextStatisticsContribution::try_present(
        partition,
        fingerprint.finalize().into(),
        analyzed.token_count,
        analyzed.unique_terms.clone(),
    )
    .map_err(model_error)
}

/// Returns the encoded key/value bytes of a present contribution's term rows
/// and the entity marker holding it, from its distinct-term totals.
///
/// Term keys are fixed-width fingerprints and every counter, the marker's
/// fingerprint included, is fixed-width. Each term therefore adds one term
/// row and one marker entry that differ from a one-byte term's only by its
/// own bytes, and an observed or written row has these bytes whatever its
/// document frequency.
pub(super) fn contribution_row_bytes(
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    entity: index_keys::IndexEntity,
    partition: &work::TextPartition,
    unique_terms: u64,
    unique_term_bytes: u64,
) -> Result<u64> {
    let len = |bytes: &[u8]| u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    let one_byte_term = Bytes::from_static(b"a");
    let term_row = len(&term_key(
        scope,
        index_id,
        generation,
        partition,
        &one_byte_term,
    ))
    .saturating_add(len(&index_values::encode_term_statistics(
        &work::TextTermStatisticsValue::try_new(
            index_id,
            generation,
            partition.clone(),
            one_byte_term.clone(),
            1,
        )
        .map_err(model_error)?,
    )));
    let marker_value = |terms: Vec<Bytes>| {
        work::TextStatisticsContribution::try_present(partition.clone(), [0; 32], 0, terms)
            .map_err(model_error)
            .map(|contribution| {
                len(&index_values::encode_statistics_entity(
                    &work::TextStatisticsEntityValue {
                        index_id,
                        generation,
                        entity_kind: entity.kind,
                        entity_id: entity.id,
                        contribution,
                    },
                ))
            })
    };
    let empty_marker = marker_value(Vec::new())?;
    let marker_entry = marker_value(vec![one_byte_term])?.saturating_sub(empty_marker);
    let marker_key = len(&scoped_key(
        scope,
        index_keys::ScopedKey::TextStatisticsEntity(index_keys::TextStatisticsEntityKey {
            index_id,
            generation,
            entity,
        }),
    ));
    Ok(unique_terms
        .saturating_mul(term_row.saturating_add(marker_entry).saturating_sub(2))
        .saturating_add(unique_term_bytes.saturating_mul(2))
        .saturating_add(marker_key)
        .saturating_add(empty_marker))
}

/// Returns the rows and encoded key/value bytes of one present contribution's
/// term rows and the entity marker holding it, encoding every row.
///
/// Tests pin [`contribution_row_bytes`] to this reference.
#[cfg(test)]
pub(super) fn contribution_rows(
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    entity: index_keys::IndexEntity,
    contribution: &work::TextStatisticsContribution,
) -> Result<(u64, u64)> {
    let work::TextStatisticsContribution::Present {
        partition, terms, ..
    } = contribution
    else {
        return Err(corruption(
            "an absent text contribution has no statistics rows",
        ));
    };
    let len = |bytes: &[u8]| u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    let term_bytes = terms.iter().try_fold(0_u64, |total, term| {
        let value = index_values::encode_term_statistics(
            &work::TextTermStatisticsValue::try_new(
                index_id,
                generation,
                partition.clone(),
                term.clone(),
                1,
            )
            .map_err(model_error)?,
        );
        Ok::<_, HelixDbError>(
            total
                .saturating_add(len(&term_key(scope, index_id, generation, partition, term)))
                .saturating_add(len(&value)),
        )
    })?;
    let marker_key = scoped_key(
        scope,
        index_keys::ScopedKey::TextStatisticsEntity(index_keys::TextStatisticsEntityKey {
            index_id,
            generation,
            entity,
        }),
    );
    let marker_value = index_values::encode_statistics_entity(&work::TextStatisticsEntityValue {
        index_id,
        generation,
        entity_kind: entity.kind,
        entity_id: entity.id,
        contribution: contribution.clone(),
    });
    Ok((
        u64::try_from(terms.len())
            .unwrap_or(u64::MAX)
            .saturating_add(1),
        term_bytes
            .saturating_add(len(&marker_key))
            .saturating_add(len(&marker_value)),
    ))
}

/// Returns the encoded key/value bytes of one partition's corpus row.
pub(super) fn corpus_row_bytes(
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    partition: &work::TextPartition,
) -> Result<u64> {
    let key = corpus_key(scope, index_id, generation, partition);
    let value = index_values::encode_corpus_statistics(
        &work::TextCorpusStatisticsValue::try_new(index_id, generation, partition.clone(), 1, 1)
            .map_err(model_error)?,
    );
    Ok(u64::try_from(key.len().saturating_add(value.len())).unwrap_or(u64::MAX))
}

/// One exact row observation and its desired replacement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PreparedStatisticsRow {
    pub(crate) key: Bytes,
    pub(crate) observed: Option<Bytes>,
    pub(crate) replacement: Option<Bytes>,
}

/// Complete transaction-local statistics transition for one entity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PreparedTextStatisticsTransition {
    rows: Vec<PreparedStatisticsRow>,
}

/// Composed statistics work for multiple entities in one atomic source batch.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PreparedTextStatisticsBatch {
    rows: BTreeMap<Bytes, PreparedStatisticsRow>,
    prefetched: HashMap<Bytes, Option<Bytes>>,
}

struct TextStatisticsTransitionRequest<'a> {
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    entity: index_keys::IndexEntity,
    marker_observed: Option<Bytes>,
    accounted: Option<&'a work::TextStatisticsContribution>,
    desired: work::TextStatisticsContribution,
    missing_absent_marker: MissingAbsentMarkerPolicy,
    batch: Option<&'a PreparedTextStatisticsBatch>,
}

/// Closed persistence policy for a missing marker whose desired state is absent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MissingAbsentMarkerPolicy {
    /// Active has no delayed source scan, so a never-accounted entity stays unrepresented.
    KeepMissing,
    /// BUILD must tombstone a concurrent absence before a delayed source scan reaches it.
    Persist,
}

impl PreparedTextStatisticsBatch {
    /// Adds one transition while preserving the first database observation and
    /// exposing the latest replacement to later transition preparation.
    pub(crate) fn push(&mut self, transition: PreparedTextStatisticsTransition) -> Result<()> {
        for row in transition.rows {
            match self.rows.get_mut(&row.key) {
                Some(composed) => {
                    if composed.replacement != row.observed {
                        return Err(corruption(
                            "text statistics batch contains a discontinuous row transition",
                        ));
                    }
                    composed.replacement = row.replacement;
                }
                None => {
                    self.rows.insert(row.key.clone(), row);
                }
            }
        }
        Ok(())
    }

    /// Consumes the batch as each row's first observation and final replacement.
    pub(crate) fn into_rows(self) -> impl Iterator<Item = PreparedStatisticsRow> {
        self.rows.into_values()
    }

    fn effective_value(&self, key: &[u8]) -> Option<Option<Bytes>> {
        self.rows.get(key).map(|row| row.replacement.clone())
    }

    fn prefetched_value(&self, key: &[u8]) -> Option<Option<Bytes>> {
        self.prefetched.get(key).cloned()
    }

    pub(crate) async fn prefetch(
        &mut self,
        transaction: &DbTransaction,
        keys: impl IntoIterator<Item = Bytes>,
    ) -> Result<()> {
        const PREFETCH_MULTI_GET_CHUNK: usize = 4_096;
        let mut missing = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for key in keys {
            if self.rows.contains_key(&key) || self.prefetched.contains_key(&key) {
                continue;
            }
            if seen.insert(key.clone()) {
                missing.push(key);
            }
        }
        for chunk in missing.chunks(PREFETCH_MULTI_GET_CHUNK) {
            let values = transaction.multi_get(chunk).await?;
            for (key, value) in chunk.iter().cloned().zip(values) {
                self.prefetched.insert(key, value);
            }
        }
        Ok(())
    }

    pub(crate) fn incremental_measurements(
        &self,
        transition: &PreparedTextStatisticsTransition,
    ) -> (u64, u64, u64) {
        let row_bytes = |key: &Bytes, value: Option<&Bytes>| {
            u64::try_from(key.len().saturating_add(value.map_or(0, Bytes::len))).unwrap_or(u64::MAX)
        };
        transition
            .rows
            .iter()
            .fold((0_u64, 0_u64, 0_u64), |(input, ops, output), row| {
                match self.rows.get(&row.key) {
                    None => {
                        let dirty = row.replacement != row.observed;
                        (
                            input.saturating_add(row_bytes(&row.key, row.observed.as_ref())),
                            ops.saturating_add(u64::from(dirty)),
                            output.saturating_add(if dirty {
                                row_bytes(&row.key, row.replacement.as_ref())
                            } else {
                                0
                            }),
                        )
                    }
                    Some(existing) => {
                        let was_dirty = existing.replacement != existing.observed;
                        let is_dirty = row.replacement != existing.observed;
                        let prev_out = if was_dirty {
                            row_bytes(&existing.key, existing.replacement.as_ref())
                        } else {
                            0
                        };
                        let next_out = if is_dirty {
                            row_bytes(&row.key, row.replacement.as_ref())
                        } else {
                            0
                        };
                        let added_ops = u64::from(!was_dirty && is_dirty);
                        (
                            input,
                            ops.saturating_add(added_ops),
                            output.saturating_add(next_out.saturating_sub(prev_out)),
                        )
                    }
                }
            })
    }

    #[cfg(test)]
    pub(crate) async fn validate(&self, transaction: &DbTransaction) -> Result<()> {
        let keys = self.rows.keys().cloned().collect::<Vec<_>>();
        let observations = if keys.is_empty() {
            Vec::new()
        } else {
            transaction.multi_get(&keys).await?
        };
        for (row, observed) in self.rows.values().zip(observations) {
            if observed != row.observed {
                return Err(corruption(
                    "text statistics batch input changed after transactional preparation",
                ));
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn stage_validated(&self, transaction: &DbTransaction) -> Result<()> {
        self.stage_transaction_observed(transaction)
    }

    /// Stages a batch prepared from this transaction's conflict-tracked reads.
    ///
    /// No second read can strengthen validation inside the same snapshot. The
    /// serializable commit remains the authority for concurrent changes.
    pub(crate) fn stage_transaction_observed(&self, transaction: &DbTransaction) -> Result<()> {
        for row in self.rows.values() {
            if row.replacement == row.observed {
                continue;
            }
            match &row.replacement {
                Some(value) => Mutation::put(transaction, &row.key, value)?,
                None => transaction.delete(&row.key)?,
            }
        }
        Ok(())
    }

    /// Returns exact unique database reads and final writes for the composed batch.
    pub(crate) fn measurements(&self) -> (u64, u64, u64) {
        self.rows
            .values()
            .fold((0_u64, 0_u64, 0_u64), |(input, operations, output), row| {
                let key_len = u64::try_from(row.key.len()).unwrap_or(u64::MAX);
                (
                    input.saturating_add(
                        key_len.saturating_add(
                            row.observed
                                .as_ref()
                                .map_or(0, |value| u64::try_from(value.len()).unwrap_or(u64::MAX)),
                        ),
                    ),
                    operations.saturating_add(u64::from(row.replacement != row.observed)),
                    output.saturating_add(if row.replacement != row.observed {
                        key_len.saturating_add(
                            row.replacement
                                .as_ref()
                                .map_or(0, |value| u64::try_from(value.len()).unwrap_or(u64::MAX)),
                        )
                    } else {
                        0
                    }),
                )
            })
    }
}

impl PreparedTextStatisticsTransition {
    /// Borrows the sorted unique physical row transitions.
    pub(crate) fn rows(&self) -> &[PreparedStatisticsRow] {
        &self.rows
    }
}

/// One entity's statistics transition from its accounted contribution.
///
/// Active publication replaces the accounted contribution with a queued
/// document's; a hidden build replaces it with the document it builds.
pub(crate) struct TextStatisticsMutation {
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    entity: index_keys::IndexEntity,
    before: work::TextStatisticsContribution,
    after: work::TextStatisticsContribution,
}

impl TextStatisticsMutation {
    pub(crate) fn new(
        scope: DataScope,
        index_id: index_lifecycle::IndexId,
        generation: index_lifecycle::IndexGenerationId,
        entity: index_keys::IndexEntity,
        before: work::TextStatisticsContribution,
        after: work::TextStatisticsContribution,
    ) -> Self {
        Self {
            scope,
            index_id,
            generation,
            entity,
            before,
            after,
        }
    }
}

/// Returns the contribution currently accounted for one entity.
///
/// Queued publication uses this physical marker, composed with earlier
/// transitions in the same epoch, as the previous indexed representation.
pub(crate) async fn accounted_contribution(
    transaction: &DbTransaction,
    batch: &PreparedTextStatisticsBatch,
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    entity: index_keys::IndexEntity,
) -> Result<work::TextStatisticsContribution> {
    Ok(read_marker(
        transaction,
        Some(batch),
        scope,
        index_id,
        generation,
        entity,
    )
    .await?
    .map_or(work::TextStatisticsContribution::Absent, |(_, marker)| {
        marker.contribution
    }))
}

/// Prepares one transition against the latest state of a composed batch.
///
/// `before` must equal the entity's accounted marker.
pub(crate) async fn prepare_mutation_in_batch(
    transaction: &DbTransaction,
    batch: &PreparedTextStatisticsBatch,
    mutation: TextStatisticsMutation,
) -> Result<PreparedTextStatisticsTransition> {
    let TextStatisticsMutation {
        scope,
        index_id,
        generation,
        entity,
        before,
        after,
    } = mutation;
    let marker = read_marker(
        transaction,
        Some(batch),
        scope,
        index_id,
        generation,
        entity,
    )
    .await?;
    match (
        &before,
        marker.as_ref().map(|(_, marker)| &marker.contribution),
    ) {
        (work::TextStatisticsContribution::Present { .. }, Some(actual)) if actual == &before => {}
        (work::TextStatisticsContribution::Present { .. }, _) => {
            return Err(corruption(
                "text statistics marker is absent or disagrees with its accounted contribution",
            ));
        }
        (
            work::TextStatisticsContribution::Absent,
            Some(work::TextStatisticsContribution::Present { .. }),
        ) => {
            return Err(corruption(
                "text statistics marker retains a contribution accounted as absent",
            ));
        }
        (work::TextStatisticsContribution::Absent, None | Some(_)) => {}
    }
    let accounted = marker.as_ref().map(|(_, marker)| &marker.contribution);
    prepare_transition(
        transaction,
        TextStatisticsTransitionRequest {
            scope,
            index_id,
            generation,
            entity,
            marker_observed: marker.as_ref().map(|(bytes, _)| bytes.clone()),
            accounted,
            desired: after,
            missing_absent_marker: MissingAbsentMarkerPolicy::KeepMissing,
            batch: Some(batch),
        },
    )
    .await
}

/// Prepares one source contribution against the latest state of a composed batch.
pub(crate) async fn prepare_source_scan_in_batch(
    transaction: &DbTransaction,
    batch: &PreparedTextStatisticsBatch,
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    entity: index_keys::IndexEntity,
    current: work::TextStatisticsContribution,
) -> Result<Option<PreparedTextStatisticsTransition>> {
    if read_marker(
        transaction,
        Some(batch),
        scope,
        index_id,
        generation,
        entity,
    )
    .await?
    .is_some()
    {
        return Ok(None);
    }
    prepare_transition(
        transaction,
        TextStatisticsTransitionRequest {
            scope,
            index_id,
            generation,
            entity,
            marker_observed: None,
            accounted: None,
            desired: current,
            missing_absent_marker: MissingAbsentMarkerPolicy::Persist,
            batch: Some(batch),
        },
    )
    .await
    .map(Some)
}

/// Loads and validates one exact generation-owned entity accounting marker.
pub(crate) async fn load_entity_contribution(
    reader: &(impl DbReadOps + Send + Sync),
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    entity: index_keys::IndexEntity,
) -> Result<Option<work::TextStatisticsContribution>> {
    let key = scoped_key(
        scope,
        index_keys::ScopedKey::TextStatisticsEntity(index_keys::TextStatisticsEntityKey {
            index_id,
            generation,
            entity,
        }),
    );
    let Some(value) = reader.get(key).await? else {
        return Ok(None);
    };
    let marker = index_values::decode_statistics_entity(&value)?;
    if marker.index_id != index_id
        || marker.generation != generation
        || marker.entity_kind != entity.kind
        || marker.entity_id != entity.id
    {
        return Err(corruption(
            "text statistics entity key/value ownership mismatch",
        ));
    }
    Ok(Some(marker.contribution))
}

async fn prepare_transition(
    transaction: &DbTransaction,
    request: TextStatisticsTransitionRequest<'_>,
) -> Result<PreparedTextStatisticsTransition> {
    let TextStatisticsTransitionRequest {
        scope,
        index_id,
        generation,
        entity,
        marker_observed,
        accounted,
        desired,
        missing_absent_marker,
        batch,
    } = request;
    let mut partition_deltas = BTreeMap::<work::TextPartition, (i8, i128)>::new();
    let mut term_deltas = BTreeMap::<(work::TextPartition, Bytes), i8>::new();
    if let Some(work::TextStatisticsContribution::Present {
        partition,
        token_count,
        terms,
        ..
    }) = accounted
    {
        add_partition_delta(
            &mut partition_deltas,
            partition.clone(),
            -1,
            -i128::from(*token_count),
        )?;
        for term in terms {
            add_term_delta(&mut term_deltas, partition.clone(), term.clone(), -1)?;
        }
    }
    if let work::TextStatisticsContribution::Present {
        partition,
        token_count,
        terms,
        ..
    } = &desired
    {
        add_partition_delta(
            &mut partition_deltas,
            partition.clone(),
            1,
            i128::from(*token_count),
        )?;
        for term in terms {
            add_term_delta(&mut term_deltas, partition.clone(), term.clone(), 1)?;
        }
    }

    let mut rows = Vec::new();
    let mut resulting_document_counts = BTreeMap::new();
    for (partition, (document_delta, token_delta)) in partition_deltas {
        let key = corpus_key(scope, index_id, generation, &partition);
        let observed = read_value(transaction, batch, &key).await?;
        let (document_count, total_token_count) = match observed.as_deref() {
            Some(value) => {
                let statistics = decode_corpus(value)?;
                validate_corpus_owner(&statistics, index_id, generation, &partition)?;
                (statistics.document_count, statistics.total_token_count)
            }
            None => (0, 0),
        };
        let next_document_count = apply_signed(document_count, i128::from(document_delta))?;
        let next_total_token_count = apply_signed(total_token_count, token_delta)?;
        if next_document_count == 0 && next_total_token_count != 0 {
            return Err(corruption(
                "empty text corpus retains a non-zero token count",
            ));
        }
        let replacement = Some(index_values::encode_corpus_statistics(
            &work::TextCorpusStatisticsValue::try_new(
                index_id,
                generation,
                partition.clone(),
                next_document_count,
                next_total_token_count,
            )
            .map_err(model_error)?,
        ));
        resulting_document_counts.insert(partition, next_document_count);
        rows.push(PreparedStatisticsRow {
            key,
            observed,
            replacement,
        });
    }

    for ((partition, term), delta) in term_deltas {
        let document_count = match resulting_document_counts.get(&partition) {
            Some(count) => *count,
            None => {
                read_document_count(transaction, batch, scope, index_id, generation, &partition)
                    .await?
            }
        };
        let key = term_key(scope, index_id, generation, &partition, &term);
        let observed = read_value(transaction, batch, &key).await?;
        let document_frequency = match observed.as_deref() {
            Some(value) => {
                let statistics = decode_term(value)?;
                validate_term_owner(&statistics, index_id, generation, &partition, &term)?;
                statistics.document_frequency
            }
            None => 0,
        };
        let next_document_frequency = apply_signed(document_frequency, i128::from(delta))?;
        if next_document_frequency > document_count {
            return Err(corruption(
                "text term document frequency exceeds corpus document count",
            ));
        }
        let replacement = if next_document_frequency == 0 {
            None
        } else {
            Some(index_values::encode_term_statistics(
                &work::TextTermStatisticsValue::try_new(
                    index_id,
                    generation,
                    partition,
                    term,
                    next_document_frequency,
                )
                .map_err(model_error)?,
            ))
        };
        rows.push(PreparedStatisticsRow {
            key,
            observed,
            replacement,
        });
    }

    let marker_key = scoped_key(
        scope,
        index_keys::ScopedKey::TextStatisticsEntity(index_keys::TextStatisticsEntityKey {
            index_id,
            generation,
            entity,
        }),
    );
    let marker_replacement = match (&desired, marker_observed.as_ref(), missing_absent_marker) {
        (
            work::TextStatisticsContribution::Absent,
            None,
            MissingAbsentMarkerPolicy::KeepMissing,
        ) => None,
        (_, _, MissingAbsentMarkerPolicy::KeepMissing | MissingAbsentMarkerPolicy::Persist) => {
            Some(index_values::encode_statistics_entity(
                &work::TextStatisticsEntityValue {
                    index_id,
                    generation,
                    entity_kind: entity.kind,
                    entity_id: entity.id,
                    contribution: desired,
                },
            ))
        }
    };
    rows.push(PreparedStatisticsRow {
        key: marker_key,
        observed: marker_observed,
        replacement: marker_replacement,
    });
    rows.sort_by(|left, right| left.key.cmp(&right.key));
    let mut unique = BTreeSet::new();
    if !rows.iter().all(|row| unique.insert(row.key.clone())) {
        return Err(corruption(
            "text statistics transition produced a duplicate row",
        ));
    }
    Ok(PreparedTextStatisticsTransition { rows })
}

fn add_partition_delta(
    deltas: &mut BTreeMap<work::TextPartition, (i8, i128)>,
    partition: work::TextPartition,
    documents: i8,
    tokens: i128,
) -> Result<()> {
    let entry = deltas.entry(partition).or_default();
    entry.0 = entry
        .0
        .checked_add(documents)
        .ok_or_else(|| corruption("text document-count delta overflowed"))?;
    entry.1 = entry
        .1
        .checked_add(tokens)
        .ok_or_else(|| corruption("text token-count delta overflowed"))?;
    Ok(())
}

fn add_term_delta(
    deltas: &mut BTreeMap<(work::TextPartition, Bytes), i8>,
    partition: work::TextPartition,
    term: Bytes,
    delta: i8,
) -> Result<()> {
    let entry = deltas.entry((partition, term)).or_default();
    *entry = entry
        .checked_add(delta)
        .ok_or_else(|| corruption("text document-frequency delta overflowed"))?;
    Ok(())
}

fn apply_signed(current: u64, delta: i128) -> Result<u64> {
    let next = i128::from(current)
        .checked_add(delta)
        .ok_or_else(|| corruption("text statistics arithmetic overflowed"))?;
    u64::try_from(next).map_err(|_| corruption("text statistics arithmetic underflowed"))
}

async fn read_document_count(
    transaction: &DbTransaction,
    batch: Option<&PreparedTextStatisticsBatch>,
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    partition: &work::TextPartition,
) -> Result<u64> {
    let key = corpus_key(scope, index_id, generation, partition);
    let Some(value) = read_value(transaction, batch, &key).await? else {
        return Ok(0);
    };
    let statistics = decode_corpus(&value)?;
    validate_corpus_owner(&statistics, index_id, generation, partition)?;
    Ok(statistics.document_count)
}

/// Reads one entity's marker bytes and value through a composed batch.
pub(super) async fn read_marker(
    transaction: &DbTransaction,
    batch: Option<&PreparedTextStatisticsBatch>,
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    entity: index_keys::IndexEntity,
) -> Result<Option<(Bytes, work::TextStatisticsEntityValue)>> {
    let key = scoped_key(
        scope,
        index_keys::ScopedKey::TextStatisticsEntity(index_keys::TextStatisticsEntityKey {
            index_id,
            generation,
            entity,
        }),
    );
    let Some(value) = read_value(transaction, batch, &key).await? else {
        return Ok(None);
    };
    let marker = index_values::decode_statistics_entity(&value)?;
    if marker.index_id != index_id
        || marker.generation != generation
        || marker.entity_kind != entity.kind
        || marker.entity_id != entity.id
    {
        return Err(corruption(
            "text statistics entity key/value ownership mismatch",
        ));
    }
    Ok(Some((value, marker)))
}

async fn read_value(
    transaction: &DbTransaction,
    batch: Option<&PreparedTextStatisticsBatch>,
    key: &[u8],
) -> Result<Option<Bytes>> {
    if let Some(value) = batch.and_then(|batch| batch.effective_value(key)) {
        return Ok(value);
    }
    if let Some(value) = batch.and_then(|batch| batch.prefetched_value(key)) {
        return Ok(value);
    }
    Ok(transaction.get(key).await?)
}

pub(super) fn marker_key(
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    entity: index_keys::IndexEntity,
) -> Bytes {
    scoped_key(
        scope,
        index_keys::ScopedKey::TextStatisticsEntity(index_keys::TextStatisticsEntityKey {
            index_id,
            generation,
            entity,
        }),
    )
}

/// Builds the exact corpus-statistics key for one generation partition.
pub(super) fn corpus_key(
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    partition: &work::TextPartition,
) -> Bytes {
    scoped_key(
        scope,
        index_keys::ScopedKey::TextCorpusStatistics(index_keys::TextCorpusStatisticsKey {
            index_id,
            generation,
            partition: partition.fingerprint(),
        }),
    )
}

pub(super) fn term_key(
    scope: DataScope,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    partition: &work::TextPartition,
    term: &[u8],
) -> Bytes {
    scoped_key(
        scope,
        index_keys::ScopedKey::TextTermStatistics(index_keys::TextTermStatisticsKey {
            corpus: index_keys::TextCorpusStatisticsKey {
                index_id,
                generation,
                partition: partition.fingerprint(),
            },
            term: index_keys::TextTermFingerprint::new(Sha256::digest(term).into()),
        }),
    )
}

fn scoped_key(scope: DataScope, key: index_keys::ScopedKey) -> Bytes {
    ManagedIndexKey::Data { scope, kind: key }.to_bytes()
}

/// Decodes one corpus-statistics value without accepting another work kind.
pub(super) fn decode_corpus(value: &[u8]) -> Result<work::TextCorpusStatisticsValue> {
    let statistics = index_values::decode_corpus_statistics(value)?;
    Ok(statistics)
}

fn decode_term(value: &[u8]) -> Result<work::TextTermStatisticsValue> {
    let statistics = index_values::decode_term_statistics(value)?;
    Ok(statistics)
}

/// Cross-checks corpus-statistics value ownership against its typed key.
pub(super) fn validate_corpus_owner(
    statistics: &work::TextCorpusStatisticsValue,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    partition: &work::TextPartition,
) -> Result<()> {
    if statistics.index_id != index_id
        || statistics.generation != generation
        || statistics.partition != *partition
    {
        return Err(corruption(
            "text corpus-statistics key/value ownership mismatch",
        ));
    }
    Ok(())
}

/// Validates the exact relationship between one manifest root and its corpus.
///
/// An empty root may have no row or one exact owned zero/zero row. A non-empty
/// root must have one exact owned row, including zero/zero when every immutable
/// split is stale and the live corpus is empty.
pub(super) fn validate_manifest_corpus(
    value: Option<&[u8]>,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    partition: &work::TextPartition,
    root_split_count: u64,
) -> Result<()> {
    let corpus = match value {
        Some(value) => {
            let corpus = decode_corpus(value)?;
            validate_corpus_owner(&corpus, index_id, generation, partition)?;
            Some(corpus)
        }
        None => None,
    };
    match (root_split_count, corpus) {
        (0, None) => Ok(()),
        (0, Some(corpus)) if corpus.document_count == 0 && corpus.total_token_count == 0 => Ok(()),
        (0, Some(_)) => Err(corruption(
            "empty Active text manifest retains non-empty corpus statistics",
        )),
        (_, None) => Err(corruption(
            "non-empty Active text manifest has no corpus statistics",
        )),
        (_, Some(_)) => Ok(()),
    }
}

fn validate_term_owner(
    statistics: &work::TextTermStatisticsValue,
    index_id: index_lifecycle::IndexId,
    generation: index_lifecycle::IndexGenerationId,
    partition: &work::TextPartition,
    term: &[u8],
) -> Result<()> {
    if statistics.index_id != index_id
        || statistics.generation != generation
        || statistics.partition != *partition
        || statistics.term.as_ref() != term
        || Sha256::digest(&statistics.term).as_slice() != Sha256::digest(term).as_slice()
    {
        return Err(corruption(
            "text term-statistics key/value ownership or hash mismatch",
        ));
    }
    Ok(())
}

fn model_error(error: work::IndexWorkModelError) -> HelixDbError {
    HelixDbError::InvariantViolation(format!("invalid text statistics model: {error}"))
}

fn corruption(reason: impl Into<String>) -> HelixDbError {
    HelixDbError::IndexCatalogCorruption(reason.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn corpus_value(
        index_id: index_lifecycle::IndexId,
        generation: index_lifecycle::IndexGenerationId,
        partition: &work::TextPartition,
        document_count: u64,
        total_token_count: u64,
    ) -> Bytes {
        index_values::encode_corpus_statistics(
            &work::TextCorpusStatisticsValue::try_new(
                index_id,
                generation,
                partition.clone(),
                document_count,
                total_token_count,
            )
            .expect("test corpus totals are valid"),
        )
    }

    #[test]
    fn manifest_corpus_accepts_only_canonical_root_relationships() {
        let index_id = index_lifecycle::IndexId::initial();
        let generation = index_lifecycle::IndexGenerationId::initial();
        let partition = work::TextPartition::Unpartitioned;
        let empty = corpus_value(index_id, generation, &partition, 0, 0);
        let populated = corpus_value(index_id, generation, &partition, 1, 1);

        assert!(validate_manifest_corpus(None, index_id, generation, &partition, 0).is_ok());
        assert!(
            validate_manifest_corpus(Some(&empty), index_id, generation, &partition, 0).is_ok()
        );
        assert!(
            validate_manifest_corpus(Some(&empty), index_id, generation, &partition, 1).is_ok()
        );
        assert!(
            validate_manifest_corpus(Some(&populated), index_id, generation, &partition, 1).is_ok()
        );
        assert!(matches!(
            validate_manifest_corpus(Some(&populated), index_id, generation, &partition, 0),
            Err(HelixDbError::IndexCatalogCorruption(reason))
                if reason == "empty Active text manifest retains non-empty corpus statistics"
        ));
        assert!(matches!(
            validate_manifest_corpus(None, index_id, generation, &partition, 1),
            Err(HelixDbError::IndexCatalogCorruption(reason))
                if reason == "non-empty Active text manifest has no corpus statistics"
        ));

        let cross_owned = corpus_value(
            index_lifecycle::IndexId::new(2).expect("cross-owned index ID is valid"),
            generation,
            &partition,
            0,
            0,
        );
        assert!(matches!(
            validate_manifest_corpus(
                Some(&cross_owned),
                index_id,
                generation,
                &partition,
                0
            ),
            Err(HelixDbError::IndexCatalogCorruption(reason))
                if reason == "text corpus-statistics key/value ownership mismatch"
        ));
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/index_lifecycle_text_statistics_contracts.rs"]
mod external_contracts;
