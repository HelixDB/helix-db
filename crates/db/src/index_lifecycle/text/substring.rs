//! Substring generations on the text physical lifecycle.
//!
//! A substring generation reuses the text generation's rows (stored format
//! S5): one unpartitioned manifest root (0x06) and its pages (0x07), build
//! artifacts (0x09), entity state (0x0C), the global compaction pointer
//! (0x0B) and dropped-generation entries (0x0D). It never writes BM25
//! statistics (0x10, 0x11, 0x12; S6) or builder applied state (0x04), and a
//! statistics row found under one is corruption.
//!
//! A document is the String text a definition's source projects
//! ([`project`]); its split holds the text's grams (S8, see
//! [`crate::search::substring::split`]). Queued operations name only their
//! entity (S7): the publisher reads the record again at its own snapshot.
//!
//! Contract:
//!
//! - Only `String` values are indexed; any other value, a missing property
//!   and another label project to no document and never fail a write.
//! - An indexed `String` value over [`MAX_VALUE_BYTES`] fails the write that
//!   stores it ([`admit_document`]); a build blocks on such a pre-existing
//!   row. The limit holds per value, so an all-strings document of several
//!   values may be larger.
//! - Splits at or above [`TARGET_SPLIT_BYTES`] are never merged again; the
//!   rest merge with splits of their own size tier, [`MIN_COMPACTION_FAN_IN`]
//!   to [`MAX_COMPACTION_FAN_IN`] at a time ([`select_compaction_inputs`]).
//!   There are three tiers, so once compaction keeps up a page holds at most
//!   `3 * (MIN_COMPACTION_FAN_IN - 1)` splits that can still merge.
//! - The bottom tier, which every publication feeds, merges in the small
//!   compaction lane and the larger tiers in the large lane: a large merge,
//!   which takes seconds, never holds the bottom tier back.

use std::borrow::Cow;
use std::num::{NonZeroU64, NonZeroUsize};

use bytes::Bytes;
use helix_grep::gram;

use crate::config::TextBackfillCompactionLimits;
use crate::encoding::property;
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::text::active_compaction::CompactionLane;
use crate::index_lifecycle::{work, SubstringSource, ValidatedSubstringIndexDefinition};
use crate::search::text::TextDocumentInput;

/// Largest `String` value one document indexes, in UTF-8 bytes.
pub(crate) const MAX_VALUE_BYTES: u64 = 4 * 1024 * 1024;

/// Size at which a substring split is final: compaction never merges it.
pub(crate) const TARGET_SPLIT_BYTES: u64 = 256 * 1024 * 1024;

/// Largest input of one substring compaction.
const MAX_COMPACTION_INPUT_BYTES: u64 = 256 * 1024 * 1024;

/// Largest output split of one substring compaction.
const MAX_COMPACTION_OUTPUT_BYTES: u64 = 256 * 1024 * 1024;

/// Temporary disk one substring compaction may hold: its inputs and output.
const MAX_COMPACTION_TEMPORARY_BYTES: u64 = 512 * 1024 * 1024;

/// How long the publisher waits after a substring epoch that caught up
/// (took every entity of the queue it read, and less than a full epoch is
/// queued after it) before it publishes the generation again.
///
/// Each epoch writes one split, so publishing as soon as anything is queued
/// left one small split per write batch for compaction under a steady
/// trickle of writes. Waiting gathers that trickle into about one split per
/// interval. Strong substring queries verify queued entities themselves, so
/// the wait delays no result; while a full epoch or more is queued, epochs
/// follow at once, so a backlog drains at the publisher's full rate.
pub(crate) const PARTIAL_EPOCH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// Fewest sub-target splits one Active compaction merges.
pub(crate) const MIN_COMPACTION_FAN_IN: usize = 8;

/// Most splits one compaction merges.
pub(crate) const MAX_COMPACTION_FAN_IN: usize = 64;

// A compaction reserves its whole input and the largest output on disk, so
// the reservation must fit the temporary ceiling or no merge would run.
const _: () = assert!(
    MAX_COMPACTION_OUTPUT_BYTES <= MAX_COMPACTION_TEMPORARY_BYTES - MAX_COMPACTION_INPUT_BYTES
);
const _: () = assert!(MIN_COMPACTION_FAN_IN >= 2 && MIN_COMPACTION_FAN_IN <= MAX_COMPACTION_FAN_IN);

/// Compaction limits of substring generations, with the configured
/// manifest-page ceiling. These are substring constants, not configuration.
pub(crate) fn compaction_limits(max_manifest_bytes: NonZeroU64) -> TextBackfillCompactionLimits {
    TextBackfillCompactionLimits::new(
        NonZeroUsize::new(MAX_COMPACTION_FAN_IN).expect("the fan-in constant is positive"),
        NonZeroU64::new(MAX_COMPACTION_INPUT_BYTES).expect("the input constant is positive"),
        NonZeroU64::new(MAX_COMPACTION_TEMPORARY_BYTES)
            .expect("the temporary constant is positive"),
        NonZeroU64::new(MAX_COMPACTION_OUTPUT_BYTES).expect("the output constant is positive"),
        max_manifest_bytes,
    )
}

/// Decodes the fields of a stored row that [`project`] reads: the label and
/// the source property, or every property for an all-strings source.
///
/// [`project`] answers on the result exactly as on the complete row.
pub(crate) fn decode_source(
    definition: &ValidatedSubstringIndexDefinition,
    value: &[u8],
    scratch: &mut property::view::Scratch,
) -> std::result::Result<Vec<property::Property>, crate::encoding::error::EncodingError> {
    match definition.source() {
        SubstringSource::Property(source) => {
            property::view::decode_selected(value, scratch, |name| {
                name == "$label" || name == source.as_str()
            })
        }
        SubstringSource::AllStrings => property::view::decode_selected(value, scratch, |_| true),
    }
}

/// The `String` values a definition's source indexes in one row, in stored
/// order; none when the row does not carry the definition's label.
///
/// A property source reads the first property of its name, and only when it
/// holds a `String`; an all-strings source reads every `String` user
/// property (a name without a `$` prefix). Every other value, a `DateTime`
/// included, is not indexed.
fn indexed_values<'p>(
    definition: &ValidatedSubstringIndexDefinition,
    properties: &'p [property::Property],
) -> impl Iterator<Item = &'p str> {
    let label = definition.label().as_str();
    let labelled = properties
        .iter()
        .find(|property| property.name == "$label")
        .is_some_and(|property| property.value.as_str() == Some(label));
    let source = match definition.source() {
        SubstringSource::Property(source) => Some(source.as_str()),
        SubstringSource::AllStrings => None,
    };
    let first = source.and_then(|source| {
        properties
            .iter()
            .position(|property| property.name == source)
    });
    properties
        .iter()
        .enumerate()
        .filter(move |(position, property)| {
            labelled
                && match source {
                    Some(_) => first == Some(*position),
                    None => !property.name.starts_with('$'),
                }
        })
        .filter_map(|(_, property)| property.value.as_str())
}

/// Projects one row to the text a substring generation indexes, or `None`
/// when the row is not a document of it: its indexed values
/// ([`indexed_values`]) joined with `\n`, and none when there is none.
pub(crate) fn project<'p>(
    definition: &ValidatedSubstringIndexDefinition,
    properties: &'p [property::Property],
) -> Option<Cow<'p, str>> {
    let mut values = indexed_values(definition, properties);
    let first = values.next()?;
    Some(values.fold(Cow::Borrowed(first), |joined, text| {
        let mut joined = joined.into_owned();
        joined.push('\n');
        joined.push_str(text);
        Cow::Owned(joined)
    }))
}

/// Whether two rows index the same values, so a write between them cannot
/// change the document. Rows whose different values join to the same text
/// count as different: that only queues a document that is already right.
pub(crate) fn same_document(
    definition: &ValidatedSubstringIndexDefinition,
    before: &[property::Property],
    after: &[property::Property],
) -> bool {
    indexed_values(definition, before).eq(indexed_values(definition, after))
}

/// Bytes of the largest value a row's document indexes, or `None` when the
/// row is not a document. [`MAX_VALUE_BYTES`] bounds each value.
pub(crate) fn largest_value_bytes(
    definition: &ValidatedSubstringIndexDefinition,
    properties: &[property::Property],
) -> Option<u64> {
    indexed_values(definition, properties)
        .map(|text| u64::try_from(text.len()).unwrap_or(u64::MAX))
        .max()
}

/// Admits the indexed values of one row, or fails with the typed limit when
/// one is over [`MAX_VALUE_BYTES`].
pub(crate) fn admit_document(
    definition: &ValidatedSubstringIndexDefinition,
    properties: &[property::Property],
) -> Result<()> {
    match largest_value_bytes(definition, properties) {
        Some(observed) if observed > MAX_VALUE_BYTES => {
            Err(HelixDbError::ActiveTextMutationLimitExceeded {
                resource: crate::error::ActiveTextMutationResource::SubstringDocumentBytes,
                observed,
                limit: MAX_VALUE_BYTES,
            })
        }
        Some(_) | None => Ok(()),
    }
}

/// The smallest size tier: every split up to `TARGET / 64` (4 MiB).
const BOTTOM_TIER: u32 = 2;

/// The size tier of a split below [`TARGET_SPLIT_BYTES`]: tier `k` holds
/// sizes in `(TARGET / 8^(k+1), TARGET / 8^k]`, so tier 0 is the largest and
/// each further tier is [`MIN_COMPACTION_FAN_IN`] times smaller, down to
/// [`BOTTOM_TIER`], which holds every smaller split too.
///
/// Merging a full tier makes a split about one tier up (a little less where
/// the inputs share terms), so a byte is rewritten about once per tier
/// between its first split and the target. The bottom tier is open below so
/// that small publications never add a tier, whose outstanding splits would
/// add to every other tier's: under a trickle of writes, or as the rest of a
/// backlog after a full epoch, a publication is often under 512 KiB. Such
/// splits merge into a bottom split that later merges again: a few MiB
/// rewritten a few more times.
fn compaction_tier(size: u64) -> u32 {
    (TARGET_SPLIT_BYTES / size.max(1))
        .ilog(MIN_COMPACTION_FAN_IN as u64)
        .min(BOTTOM_TIER)
}

/// Selects the inputs of one Active compaction of a manifest page in `lane`.
///
/// Splits below [`TARGET_SPLIT_BYTES`] are candidates, grouped by
/// [`compaction_tier`]: the small lane takes the bottom tier, the large lane
/// the others. The lane's tier of the smallest splits that holds at least
/// [`MIN_COMPACTION_FAN_IN`] candidates is merged: its smallest (ties by page
/// position), up to [`MAX_COMPACTION_FAN_IN`], while their total stays within
/// the input ceiling, and only when at least two fit; otherwise the next
/// larger tier is tried. The result is in page order.
///
/// Merging only within a tier bounds the work: a split is never merged with
/// splits many times smaller than itself, so a large split is not rewritten
/// to absorb a few small ones, and each tier keeps fewer than
/// [`MIN_COMPACTION_FAN_IN`] splits outstanding once compaction keeps up.
/// The lanes' tiers are disjoint, so merges running in the two lanes at once
/// never share an input.
pub(crate) fn select_compaction_inputs(
    entries: &[work::SplitRef],
    lane: CompactionLane,
) -> Option<Vec<usize>> {
    let mut tiers = std::collections::BTreeMap::<std::cmp::Reverse<u32>, Vec<(u64, usize)>>::new();
    entries
        .iter()
        .enumerate()
        .filter(|(_, split)| split.total_size() < TARGET_SPLIT_BYTES)
        .map(|(index, split)| (compaction_tier(split.total_size()), index, split))
        .filter(|(tier, _, _)| match lane {
            CompactionLane::Small => *tier == BOTTOM_TIER,
            CompactionLane::Large => *tier < BOTTOM_TIER,
        })
        .for_each(|(tier, index, split)| {
            tiers
                .entry(std::cmp::Reverse(tier))
                .or_default()
                .push((split.total_size(), index));
        });
    let input_limit = MAX_COMPACTION_INPUT_BYTES.min(TARGET_SPLIT_BYTES);
    tiers.into_values().find_map(|mut tier| {
        if tier.len() < MIN_COMPACTION_FAN_IN {
            return None;
        }
        tier.sort_unstable();
        let mut total = 0_u64;
        let mut selected = tier
            .into_iter()
            .take(MAX_COMPACTION_FAN_IN)
            .take_while(|(size, _)| {
                total = total.saturating_add(*size);
                total <= input_limit
            })
            .map(|(_, index)| index)
            .collect::<Vec<_>>();
        if selected.len() < 2 {
            return None;
        }
        selected.sort_unstable();
        Some(selected)
    })
}

/// One uploaded-ready split: its immutable payload and exact reference.
pub(crate) struct BuiltSplit {
    pub(crate) payload: Bytes,
    pub(crate) split: work::SplitRef,
}

/// Documents per run of a split built in parallel: a batch of more is cut
/// into runs, at most one per two available cores.
const DOCUMENTS_PER_RUN: usize = 128;

/// Builds `documents` into one single-segment split on the maintenance
/// build pool ([`crate::index_lifecycle::background`]), or none when there is no
/// document.
///
/// A batch of more than [`DOCUMENTS_PER_RUN`] documents is cut into runs,
/// at most one per two available cores, built at once and merged into the
/// one split: a stream of publications leaves splits as large as its
/// batches. Half the cores bound a batch so that the requests whose writes
/// it indexes keep the other half: on a 2 vCPU bench host, two runs nearly
/// doubled the p95 latency of edge writes made during a sustained ingest.
/// The split's pruning summary is
/// [`work::SplitPruning::Unavailable`]: a substring split is never skipped
/// by term summaries.
pub(crate) async fn build_split(
    scheme: gram::Scheme,
    documents: Vec<TextDocumentInput>,
) -> Result<Option<BuiltSplit>> {
    let half_the_cores =
        (std::thread::available_parallelism().map_or(1, NonZeroUsize::get) / 2).max(1);
    let runs = NonZeroUsize::new(
        documents
            .len()
            .div_ceil(DOCUMENTS_PER_RUN)
            .clamp(1, half_the_cores),
    )
    .expect("the run count is clamped to at least one");
    build_split_in_runs(scheme, documents, runs).await
}

/// [`build_split`] with at most `runs` runs.
async fn build_split_in_runs(
    scheme: gram::Scheme,
    documents: Vec<TextDocumentInput>,
    runs: NonZeroUsize,
) -> Result<Option<BuiltSplit>> {
    let builds = split_runs(documents, runs).into_iter().map(|run| {
        crate::index_lifecycle::background::run(
            crate::index_lifecycle::background::Work::Build,
            move || {
                crate::search::substring::split::build_segment(
                    scheme,
                    run.into_iter().map(|document| {
                        crate::search::substring::split::SubstringSplitDocument {
                            entity_id: document.entity_id,
                            logical_version: document.logical_version,
                            grams: gram::index_grams(&document.text),
                        }
                    }),
                )
            },
        )
    });
    let mut segments = futures::future::try_join_all(builds)
        .await?
        .into_iter()
        .filter_map(Result::transpose)
        .collect::<Result<Vec<_>>>()?;
    let built = match segments.len() {
        0 => return Ok(None),
        1 => {
            let segment = segments.pop().expect("one segment was built");
            crate::index_lifecycle::background::run(
                crate::index_lifecycle::background::Work::Build,
                move || segment.bundle(),
            )
            .await??
        }
        _ => {
            crate::index_lifecycle::background::run(
                crate::index_lifecycle::background::Work::Build,
                move || {
                    crate::search::substring::split::SubstringSegment::merge(segments)?.bundle()
                },
            )
            .await??
        }
    };
    let (payload, split, pruning) = crate::search::text::UnpublishedTextSplit::from_built_split(
        built,
        work::SplitPruning::Unavailable,
    )
    .into_parts();
    let split = work::SplitRef::try_new(
        work::BlobRef::new(split.blob.sha256, split.blob.size_bytes),
        split.footer_offset,
        split.footer_len,
        split.hotcache_len,
        split.total_size_bytes,
        pruning,
    )
    .map_err(|error| {
        HelixDbError::InvariantViolation(format!("substring split metadata is invalid: {error}"))
    })?;
    Ok(Some(BuiltSplit { payload, split }))
}

/// Cuts `documents` into at most `max_runs` non-empty contiguous runs of
/// about equal text bytes.
fn split_runs(
    documents: Vec<TextDocumentInput>,
    max_runs: NonZeroUsize,
) -> Vec<Vec<TextDocumentInput>> {
    let runs = max_runs.get().min(documents.len()).max(1);
    let weight = |document: &TextDocumentInput| document.text.len().saturating_add(1);
    let share = documents
        .iter()
        .map(weight)
        .fold(0_usize, usize::saturating_add)
        .div_ceil(runs);
    let mut out = Vec::<Vec<TextDocumentInput>>::with_capacity(runs);
    let mut run_bytes = 0_usize;
    // A plain loop: each document either extends the open run or opens the
    // next one, depending on the bytes the open run already holds.
    for document in documents {
        let bytes = weight(&document);
        let last_run = out.len() == runs;
        match out.last_mut() {
            Some(run) if run_bytes < share || last_run => {
                run.push(document);
                run_bytes = run_bytes.saturating_add(bytes);
            }
            Some(_) | None => {
                out.push(vec![document]);
                run_bytes = bytes;
            }
        }
    }
    out
}

#[cfg(test)]
mod tests;
