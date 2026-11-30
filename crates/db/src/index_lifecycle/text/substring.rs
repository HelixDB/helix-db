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
//! - Indexed text over [`MAX_DOCUMENT_BYTES`] fails the write that stores it
//!   ([`admit_document`]); a build blocks on such a pre-existing row.
//! - Splits at or above [`TARGET_SPLIT_BYTES`] are never merged again; the
//!   rest merge [`MIN_COMPACTION_FAN_IN`] to [`MAX_COMPACTION_FAN_IN`] at a
//!   time ([`select_compaction_inputs`]).

use std::borrow::Cow;
use std::num::{NonZeroU64, NonZeroUsize};

use bytes::Bytes;
use helix_grep::gram;

use crate::config::TextBackfillCompactionLimits;
use crate::encoding::property;
use crate::error::{HelixDbError, Result};
use crate::index_lifecycle::{work, SubstringSource, ValidatedSubstringIndexDefinition};
use crate::search::text::TextDocumentInput;

/// Largest indexed text of one document, in UTF-8 bytes.
pub(crate) const MAX_DOCUMENT_BYTES: u64 = 4 * 1024 * 1024;

/// Size at which a substring split is final: compaction never merges it.
pub(crate) const TARGET_SPLIT_BYTES: u64 = 256 * 1024 * 1024;

/// Largest input of one substring compaction.
const MAX_COMPACTION_INPUT_BYTES: u64 = 256 * 1024 * 1024;

/// Largest output split of one substring compaction.
const MAX_COMPACTION_OUTPUT_BYTES: u64 = 256 * 1024 * 1024;

/// Temporary disk one substring compaction may hold: its inputs and output.
const MAX_COMPACTION_TEMPORARY_BYTES: u64 = 512 * 1024 * 1024;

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

/// Documents per publisher sub-split before another core is used.
const DOCUMENTS_PER_SUB_SPLIT: usize = 128;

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

/// Projects one row to the text a substring generation indexes, or `None`
/// when the row is not a document of it.
///
/// The row must carry the definition's label. A property source indexes the
/// first property of that name when it holds a `String`; an all-strings
/// source joins every `String` user property (names without a `$` prefix),
/// in stored order, with `\n`, and indexes nothing when there is none. Every
/// other value, a `DateTime` included, is not indexed.
pub(crate) fn project<'p>(
    definition: &ValidatedSubstringIndexDefinition,
    properties: &'p [property::Property],
) -> Option<Cow<'p, str>> {
    let label = definition.label().as_str();
    properties
        .iter()
        .find(|property| property.name == "$label")
        .filter(|property| property.value.as_str() == Some(label))?;
    match definition.source() {
        SubstringSource::Property(source) => properties
            .iter()
            .find(|property| property.name == source.as_str())?
            .value
            .as_str()
            .map(Cow::Borrowed),
        SubstringSource::AllStrings => {
            let mut strings = properties
                .iter()
                .filter(|property| !property.name.starts_with('$'))
                .filter_map(|property| property.value.as_str());
            let first = strings.next()?;
            Some(strings.fold(Cow::Borrowed(first), |joined, text| {
                let mut joined = joined.into_owned();
                joined.push('\n');
                joined.push_str(text);
                Cow::Owned(joined)
            }))
        }
    }
}

/// Admits the indexed text of one document, or fails with the typed
/// per-document limit.
pub(crate) fn admit_document(text: &str) -> Result<()> {
    let observed = u64::try_from(text.len()).unwrap_or(u64::MAX);
    if observed > MAX_DOCUMENT_BYTES {
        return Err(HelixDbError::ActiveTextMutationLimitExceeded {
            resource: crate::error::ActiveTextMutationResource::SubstringDocumentBytes,
            observed,
            limit: MAX_DOCUMENT_BYTES,
        });
    }
    Ok(())
}

/// Selects the inputs of one Active compaction of a manifest page.
///
/// Splits below [`TARGET_SPLIT_BYTES`] are candidates, smallest first (ties
/// by page position). When at least [`MIN_COMPACTION_FAN_IN`] exist, the
/// smallest are taken while their total stays within the input ceiling, up
/// to [`MAX_COMPACTION_FAN_IN`]; fewer than [`MIN_COMPACTION_FAN_IN`] that
/// fit select nothing. The result is in page order.
pub(crate) fn select_compaction_inputs(entries: &[work::SplitRef]) -> Option<Vec<usize>> {
    let mut candidates = entries
        .iter()
        .enumerate()
        .filter(|(_, split)| split.total_size() < TARGET_SPLIT_BYTES)
        .map(|(index, split)| (split.total_size(), index))
        .collect::<Vec<_>>();
    if candidates.len() < MIN_COMPACTION_FAN_IN {
        return None;
    }
    candidates.sort_unstable();
    let input_limit = MAX_COMPACTION_INPUT_BYTES.min(TARGET_SPLIT_BYTES);
    let mut total = 0_u64;
    let mut selected = candidates
        .into_iter()
        .take(MAX_COMPACTION_FAN_IN)
        .take_while(|(size, _)| {
            total = total.saturating_add(*size);
            total <= input_limit
        })
        .map(|(_, index)| index)
        .collect::<Vec<_>>();
    if selected.len() < MIN_COMPACTION_FAN_IN {
        return None;
    }
    selected.sort_unstable();
    Some(selected)
}

/// One uploaded-ready split: its immutable payload and exact reference.
pub(crate) struct BuiltSplit {
    pub(crate) payload: Bytes,
    pub(crate) split: work::SplitRef,
}

/// Builds `documents` into single-segment splits on the blocking pool.
///
/// Documents are cut into at most `max_splits` contiguous runs of about
/// equal text bytes, one split each, built in parallel. Every split's
/// pruning summary is [`work::SplitPruning::Unavailable`]: a substring
/// split is never skipped by term summaries. No documents build no split.
pub(crate) async fn build_splits(
    scheme: gram::Scheme,
    documents: Vec<TextDocumentInput>,
    max_splits: NonZeroUsize,
) -> Result<Vec<BuiltSplit>> {
    let runs = split_runs(documents, max_splits);
    let builds = runs.into_iter().map(|run| {
        tokio::task::spawn_blocking(move || {
            crate::search::substring::split::build_split(
                scheme,
                run.into_iter().map(|document| {
                    crate::search::substring::split::SubstringSplitDocument {
                        entity_id: document.entity_id,
                        logical_version: document.logical_version,
                        grams: gram::index_grams(&document.text),
                    }
                }),
            )
        })
    });
    futures::future::try_join_all(builds)
        .await
        .map_err(|error| {
            HelixDbError::InvariantViolation(format!(
                "substring split construction failed: {error}"
            ))
        })?
        .into_iter()
        .map(|built| {
            let built = built?.ok_or_else(|| {
                HelixDbError::InvariantViolation(
                    "a non-empty substring document run built no split".to_string(),
                )
            })?;
            let (payload, split, pruning) =
                crate::search::text::UnpublishedTextSplit::from_built_split(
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
                HelixDbError::InvariantViolation(format!(
                    "substring split metadata is invalid: {error}"
                ))
            })?;
            Ok(BuiltSplit { payload, split })
        })
        .collect()
}

/// The number of sub-splits a publisher epoch of `documents` builds: one per
/// [`DOCUMENTS_PER_SUB_SPLIT`] documents, at most one per available core.
pub(crate) fn publisher_sub_splits(documents: usize) -> NonZeroUsize {
    let cores = std::thread::available_parallelism().map_or(1, NonZeroUsize::get);
    NonZeroUsize::new(documents.div_ceil(DOCUMENTS_PER_SUB_SPLIT).clamp(1, cores))
        .expect("the sub-split count is clamped to at least one")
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
mod tests {
    use super::*;
    use crate::encoding::property::property_value::PropertyValue;
    use crate::encoding::property::Property;
    use crate::index_lifecycle::{IndexComponent, IndexElementKind};

    fn definition(source: SubstringSource) -> ValidatedSubstringIndexDefinition {
        ValidatedSubstringIndexDefinition::try_new(
            IndexElementKind::Node,
            "Doc",
            source,
            gram::Scheme::V1,
        )
        .unwrap()
    }

    fn property_source() -> ValidatedSubstringIndexDefinition {
        definition(SubstringSource::Property(
            IndexComponent::try_new("property", "body").unwrap(),
        ))
    }

    #[test]
    fn only_string_values_of_the_label_project_to_documents() {
        let definition = property_source();
        let row = |label: &str, value: PropertyValue| {
            vec![
                Property::string("$label", label),
                Property {
                    name: "body".to_string(),
                    value,
                },
            ]
        };
        assert_eq!(
            project(
                &definition,
                &row("Doc", PropertyValue::String("abc".into()))
            )
            .as_deref(),
            Some("abc")
        );
        assert_eq!(
            project(
                &definition,
                &row("Doc", PropertyValue::String(String::new()))
            )
            .as_deref(),
            Some("")
        );
        for value in [
            PropertyValue::Null,
            PropertyValue::I64(1),
            PropertyValue::DateTime(1),
            PropertyValue::F64(1.0),
            PropertyValue::Bool(true),
            PropertyValue::StringArray(vec!["abc".into()]),
        ] {
            assert_eq!(
                project(&definition, &row("Doc", value.clone())),
                None,
                "{value:?}"
            );
        }
        assert_eq!(
            project(
                &definition,
                &row("Other", PropertyValue::String("abc".into()))
            ),
            None
        );
        assert_eq!(
            project(&definition, &[Property::string("$label", "Doc")]),
            None
        );
        assert_eq!(
            project(&definition, &[Property::string("body", "abc")]),
            None
        );
        // The first property of the name answers, as in a stored row.
        let duplicated = [
            Property::string("$label", "Doc"),
            Property::string("body", "first"),
            Property::string("body", "second"),
        ];
        assert_eq!(project(&definition, &duplicated).as_deref(), Some("first"));
    }

    #[test]
    fn all_strings_joins_user_strings_in_stored_order() {
        let definition = definition(SubstringSource::AllStrings);
        let row = [
            Property::string("$label", "Doc"),
            Property::string("a", "one"),
            Property::i64("n", 2),
            Property::string("$hidden", "no"),
            Property::string("b", "two"),
        ];
        assert_eq!(project(&definition, &row).as_deref(), Some("one\ntwo"));
        assert_eq!(
            project(
                &definition,
                &[
                    Property::string("$label", "Doc"),
                    Property::string("a", "x")
                ]
            )
            .as_deref(),
            Some("x")
        );
        assert_eq!(
            project(
                &definition,
                &[Property::string("$label", "Doc"), Property::i64("n", 1)]
            ),
            None
        );
    }

    #[test]
    fn selective_decode_projects_like_the_complete_row() {
        let rows = [
            vec![
                Property::string("$label", "Doc"),
                Property::string("other", "x"),
                Property::string("body", "text"),
            ],
            vec![Property::string("$label", "Doc"), Property::i64("body", 3)],
            vec![Property::string("body", "text")],
            vec![],
        ];
        let mut scratch = property::view::Scratch::new();
        for source in [
            SubstringSource::Property(IndexComponent::try_new("property", "body").unwrap()),
            SubstringSource::AllStrings,
        ] {
            let definition = definition(source);
            for row in &rows {
                let encoded = property::encode_properties(row);
                let selected = decode_source(&definition, &encoded, &mut scratch).unwrap();
                assert_eq!(project(&definition, &selected), project(&definition, row));
            }
        }
    }

    #[test]
    fn documents_over_four_mebibytes_fail_with_the_typed_limit() {
        let limit = usize::try_from(MAX_DOCUMENT_BYTES).unwrap();
        assert!(admit_document(&"a".repeat(limit)).is_ok());
        assert!(matches!(
            admit_document(&"a".repeat(limit + 1)),
            Err(HelixDbError::ActiveTextMutationLimitExceeded {
                resource: crate::error::ActiveTextMutationResource::SubstringDocumentBytes,
                observed,
                limit: MAX_DOCUMENT_BYTES,
            }) if observed == MAX_DOCUMENT_BYTES + 1
        ));
    }

    fn split(size: u64) -> work::SplitRef {
        work::SplitRef::try_new(
            work::BlobRef::new([u8::try_from(size % 251).unwrap(); 32], size),
            0,
            0,
            0,
            size,
            work::SplitPruning::Unavailable,
        )
        .unwrap()
    }

    #[test]
    fn compaction_merges_the_smallest_sub_target_splits_within_the_input_ceiling() {
        let mib = 1024 * 1024;
        // Seven small splits and one at the target select nothing.
        let mut entries = (1..=7).map(|size| split(size * mib)).collect::<Vec<_>>();
        entries.push(split(TARGET_SPLIT_BYTES));
        assert_eq!(select_compaction_inputs(&entries), None);
        // An eighth small split selects every small one, in page order.
        entries.push(split(8 * mib));
        assert_eq!(
            select_compaction_inputs(&entries),
            Some(vec![0, 1, 2, 3, 4, 5, 6, 8])
        );
        // At most the fan-in ceiling, smallest first.
        let many = (0..100_u64)
            .rev()
            .map(|size| split(size + 1))
            .collect::<Vec<_>>();
        let selected = select_compaction_inputs(&many).unwrap();
        assert_eq!(selected.len(), MAX_COMPACTION_FAN_IN);
        assert_eq!(selected, (36..100).collect::<Vec<_>>());
        // Inputs stop at the input ceiling; too few that fit select nothing.
        let large = (0..10).map(|_| split(100 * mib)).collect::<Vec<_>>();
        assert_eq!(select_compaction_inputs(&large), None);
        let mixed = (0..9)
            .map(|_| split(20 * mib))
            .chain(std::iter::once(split(200 * mib)))
            .collect::<Vec<_>>();
        assert_eq!(select_compaction_inputs(&mixed), Some((0..9).collect()));
    }

    #[test]
    fn runs_cover_every_document_once_in_order() {
        let documents = (0..10_u64)
            .map(|entity_id| TextDocumentInput {
                entity_id,
                logical_version: 1,
                text: "x".repeat(usize::try_from(entity_id * 7 + 1).unwrap()),
            })
            .collect::<Vec<_>>();
        for runs in 1..=12 {
            let cut = split_runs(documents.clone(), NonZeroUsize::new(runs).unwrap());
            assert!(cut.len() <= runs.min(documents.len()), "{runs}");
            assert!(cut.iter().all(|run| !run.is_empty()), "{runs}");
            assert_eq!(cut.concat(), documents, "{runs}");
        }
        assert!(split_runs(Vec::new(), NonZeroUsize::MIN).is_empty());
    }

    #[tokio::test]
    async fn built_splits_hold_every_document_in_one_segment_each() {
        let documents = (0..300_u64)
            .map(|entity_id| TextDocumentInput {
                entity_id,
                logical_version: entity_id + 1,
                text: format!("document {entity_id} body"),
            })
            .collect::<Vec<_>>();
        let built = build_splits(gram::Scheme::V1, documents, NonZeroUsize::new(3).unwrap())
            .await
            .unwrap();
        assert!(!built.is_empty() && built.len() <= 3);
        let mut entities = Vec::new();
        for split in built {
            assert_eq!(split.split.pruning(), work::SplitPruning::Unavailable);
            assert_eq!(split.split.blob().size(), split.payload.len() as u64);
            let index = tantivy::Index::open(
                crate::search::text::open_split_directory_from_bytes(split.payload.to_vec())
                    .unwrap(),
            )
            .unwrap();
            crate::search::substring::split::SubstringSplitFields::of(
                &index.schema(),
                gram::Scheme::V1,
            )
            .unwrap();
            assert_eq!(index.searchable_segment_ids().unwrap().len(), 1);
            let reader = index.reader().unwrap();
            for segment in reader.searcher().segment_readers() {
                let ids = segment.fast_fields().u64("entity_id").unwrap();
                entities.extend((0..segment.max_doc()).map(|doc| ids.first(doc).unwrap()));
            }
        }
        entities.sort_unstable();
        assert_eq!(entities, (0..300).collect::<Vec<_>>());
        assert!(
            build_splits(gram::Scheme::V1, Vec::new(), NonZeroUsize::MIN)
                .await
                .unwrap()
                .is_empty()
        );
    }
}
