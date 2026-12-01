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
    fn values_over_four_mebibytes_fail_with_the_typed_limit() {
        let limit = usize::try_from(MAX_VALUE_BYTES).unwrap();
        let over = |source: SubstringSource, properties: Vec<Property>| {
            let mut row = vec![Property::string("$label", "Doc")];
            row.extend(properties);
            admit_document(&definition(source), &row)
        };
        let body =
            || SubstringSource::Property(IndexComponent::try_new("property", "body").unwrap());
        let is_limit = |result: Result<()>| {
            matches!(
                result,
                Err(HelixDbError::ActiveTextMutationLimitExceeded {
                    resource: crate::error::ActiveTextMutationResource::SubstringDocumentBytes,
                    observed,
                    limit: MAX_VALUE_BYTES,
                }) if observed == MAX_VALUE_BYTES + 1
            )
        };
        for source in [body(), SubstringSource::AllStrings] {
            assert!(over(
                source.clone(),
                vec![Property::string("body", "a".repeat(limit))]
            )
            .is_ok());
            assert!(is_limit(over(
                source.clone(),
                vec![Property::string("body", "a".repeat(limit + 1))]
            )));
            // Values the source does not index never fail.
            assert!(over(
                source,
                vec![Property::new(
                    "body",
                    PropertyValue::StringArray(vec!["a".repeat(limit + 1)])
                )]
            )
            .is_ok());
        }
        // A property source ignores the other properties.
        assert!(over(
            body(),
            vec![Property::string("note", "a".repeat(limit + 1))]
        )
        .is_ok());
        // An all-strings source bounds each value, not their join.
        let half = "h".repeat(limit / 2 + 1);
        let row = vec![
            Property::string("body", half.clone()),
            Property::string("note", half),
            Property::string("$hidden", "a".repeat(limit + 1)),
        ];
        assert!(over(SubstringSource::AllStrings, row.clone()).is_ok());
        let mut labelled = vec![Property::string("$label", "Doc")];
        labelled.extend(row);
        assert!(
            project(&definition(SubstringSource::AllStrings), &labelled)
                .unwrap()
                .len()
                > limit
        );
        assert!(is_limit(over(
            SubstringSource::AllStrings,
            vec![
                Property::string("body", "small"),
                Property::string("note", "a".repeat(limit + 1)),
            ]
        )));
        // Another label is no document.
        assert!(admit_document(
            &definition(SubstringSource::AllStrings),
            &[
                Property::string("$label", "Other"),
                Property::string("body", "a".repeat(limit + 1)),
            ]
        )
        .is_ok());
    }

    #[test]
    fn same_document_is_exact_for_every_value_a_source_reads() {
        let all = definition(SubstringSource::AllStrings);
        let body = property_source();
        let row = |properties: &[(&str, PropertyValue)]| {
            std::iter::once(Property::string("$label", "Doc"))
                .chain(properties.iter().map(|(name, value)| Property {
                    name: (*name).to_string(),
                    value: value.clone(),
                }))
                .collect::<Vec<_>>()
        };
        let text = |text: &str| PropertyValue::String(text.into());
        let base = row(&[("body", text("one")), ("n", PropertyValue::I64(1))]);
        // A number changing changes no document.
        let number = row(&[("body", text("one")), ("n", PropertyValue::I64(2))]);
        // A String added after the fact changes the all-strings document only.
        let added = row(&[
            ("body", text("one")),
            ("n", PropertyValue::I64(1)),
            ("extra", text("two")),
        ]);
        // String to Int retires the text.
        let retired = row(&[
            ("body", PropertyValue::I64(3)),
            ("n", PropertyValue::I64(1)),
        ]);
        // A hidden name changes nothing.
        let hidden = row(&[
            ("body", text("one")),
            ("n", PropertyValue::I64(1)),
            ("$hidden", text("x")),
        ]);
        for (after, all_same, body_same) in [
            (&base, true, true),
            (&number, true, true),
            (&added, false, true),
            (&retired, false, false),
            (&hidden, true, true),
        ] {
            assert_eq!(same_document(&all, &base, after), all_same, "{after:?}");
            assert_eq!(same_document(&body, &base, after), body_same, "{after:?}");
            // Whenever the projections differ, the values do too.
            if project(&all, &base) != project(&all, after) {
                assert!(!same_document(&all, &base, after));
            }
        }
        // A relabel is a change for both.
        let mut relabelled = base.clone();
        relabelled[0] = Property::string("$label", "Other");
        assert!(!same_document(&all, &base, &relabelled));
        assert!(!same_document(&body, &base, &relabelled));
        // Values that join to the same text still queue: never a skip that
        // could hide a change.
        let joined = row(&[("body", text("a\nb"))]);
        let split = row(&[("body", text("a")), ("note", text("b"))]);
        assert_eq!(project(&all, &joined), project(&all, &split));
        assert!(!same_document(&all, &joined, &split));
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
    fn compaction_tiers_are_factors_of_the_fan_in_below_the_target() {
        let tier = TARGET_SPLIT_BYTES / 8;
        assert_eq!(compaction_tier(TARGET_SPLIT_BYTES - 1), 0);
        assert_eq!(compaction_tier(tier + 1), 0);
        assert_eq!(compaction_tier(tier), 1);
        assert_eq!(compaction_tier(tier / 8 + 1), 1);
        assert_eq!(compaction_tier(tier / 8), BOTTOM_TIER);
        // The bottom tier is open below.
        assert_eq!(compaction_tier(tier / 64), BOTTOM_TIER);
        assert_eq!(compaction_tier(1), BOTTOM_TIER);
        assert_eq!(compaction_tier(0), BOTTOM_TIER);
    }

    #[test]
    fn compaction_merges_the_smallest_tier_of_its_lane_that_fills_within_the_input_ceiling() {
        use CompactionLane::{Large, Small};
        let kib = 1024;
        let mib = 1024 * kib;
        // Seven bottom splits, one at the target and one of a larger tier
        // select nothing.
        let mut entries = (1..=7)
            .map(|size| split(100 * kib + size))
            .collect::<Vec<_>>();
        entries.push(split(TARGET_SPLIT_BYTES));
        entries.push(split(5 * mib));
        assert_eq!(select_compaction_inputs(&entries, Small), None);
        assert_eq!(select_compaction_inputs(&entries, Large), None);
        // An eighth of the tier selects the tier alone, in page order: the
        // larger split is never rewritten to absorb small ones.
        entries.push(split(100 * kib));
        assert_eq!(
            select_compaction_inputs(&entries, Small),
            Some(vec![0, 1, 2, 3, 4, 5, 6, 9])
        );
        assert_eq!(select_compaction_inputs(&entries, Large), None);
        // Small publications share the bottom tier with larger ones.
        let bottom = (0..4)
            .map(|_| split(40 * kib))
            .chain((0..4).map(|_| split(3 * mib)))
            .collect::<Vec<_>>();
        assert_eq!(
            select_compaction_inputs(&bottom, Small),
            Some((0..8).collect())
        );
        // Each lane merges its own full tier.
        let two = (0..8)
            .map(|_| split(5 * mib))
            .chain((0..8).map(|_| split(300 * kib)))
            .collect::<Vec<_>>();
        assert_eq!(
            select_compaction_inputs(&two, Small),
            Some((8..16).collect())
        );
        assert_eq!(
            select_compaction_inputs(&two, Large),
            Some((0..8).collect())
        );
        // A full tier never takes a near-target split along, however much
        // room is left under the input ceiling.
        let near_target = (0..8)
            .map(|_| split(mib))
            .chain(std::iter::once(split(200 * mib)))
            .collect::<Vec<_>>();
        assert_eq!(
            select_compaction_inputs(&near_target, Small),
            Some((0..8).collect())
        );
        assert_eq!(select_compaction_inputs(&near_target, Large), None);
        // At most the fan-in ceiling, smallest first.
        let many = (0..100_u64)
            .rev()
            .map(|size| split(2 * kib + size))
            .collect::<Vec<_>>();
        let selected = select_compaction_inputs(&many, Small).unwrap();
        assert_eq!(selected.len(), MAX_COMPACTION_FAN_IN);
        assert_eq!(selected, (36..100).collect::<Vec<_>>());
        // The large lane takes the smaller of its full tiers first.
        let upper = (0..8)
            .map(|_| split(100 * mib))
            .chain((0..8).map(|_| split(20 * mib)))
            .collect::<Vec<_>>();
        assert_eq!(
            select_compaction_inputs(&upper, Large),
            Some((8..16).collect())
        );
        // The largest tier merges as many as fit the input ceiling, and
        // nothing when not even two fit.
        let large = (0..10).map(|_| split(100 * mib)).collect::<Vec<_>>();
        assert_eq!(select_compaction_inputs(&large, Large), Some(vec![0, 1]));
        assert_eq!(select_compaction_inputs(&large, Small), None);
        let too_large = (0..10).map(|_| split(200 * mib)).collect::<Vec<_>>();
        assert_eq!(select_compaction_inputs(&too_large, Large), None);
        // Splits that can no longer merge leave the smaller tiers merging.
        let blocked_above = too_large
            .iter()
            .copied()
            .chain((0..8).map(|_| split(5 * mib)))
            .collect::<Vec<_>>();
        assert_eq!(
            select_compaction_inputs(&blocked_above, Large),
            Some((10..18).collect())
        );
    }

    /// Whatever the sizes, the lanes select disjoint inputs below the
    /// target, the small lane bottom splits only and the large lane none.
    #[test]
    fn the_lanes_never_select_one_split() {
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for _ in 0..500 {
            let count = usize::try_from(next() % 80).unwrap();
            // Sizes spread over every tier: 2^10 to 2^29 bytes.
            let entries = (0..count)
                .map(|_| {
                    let size = 1_u64 << (10 + next() % 20);
                    split(size + next() % size)
                })
                .collect::<Vec<_>>();
            let small = select_compaction_inputs(&entries, CompactionLane::Small);
            let large = select_compaction_inputs(&entries, CompactionLane::Large);
            for (selected, bottom) in [(&small, true), (&large, false)] {
                for index in selected.iter().flatten() {
                    let size = entries[*index].total_size();
                    assert!(size < TARGET_SPLIT_BYTES);
                    assert_eq!(compaction_tier(size) == BOTTOM_TIER, bottom);
                }
            }
        }
    }

    /// A page under a steady stream of publications, each lane merging until
    /// it has nothing to merge after every publication, never holds more
    /// than `3 * (MIN_COMPACTION_FAN_IN - 1)` splits beyond one per
    /// [`TARGET_SPLIT_BYTES`] of index, the bound of the design's split
    /// target (`+ 25`) with room for publications that land while a merge
    /// runs. Merges here keep every input byte, the most a real merge keeps.
    ///
    /// With a tier per factor of eight down to the smallest publication,
    /// publications under 512 KiB made a fourth tier and 28 such splits.
    #[test]
    fn steady_publication_keeps_a_page_within_the_split_bound() {
        let outstanding = 3 * (MIN_COMPACTION_FAN_IN - 1);
        let kib = 1024;
        // A trickle (one small split per second), the rest of a backlog after
        // full epochs, full 512-document epochs, and an epoch of large
        // documents.
        for publication in [20 * kib, 150 * kib, 900 * kib, 3 * 1024 * kib] {
            let mut sizes = Vec::<u64>::new();
            let mut most = 0;
            while sizes.iter().sum::<u64>() < 2 * TARGET_SPLIT_BYTES {
                sizes.push(publication);
                // Each merge leaves fewer splits, so this ends.
                while let Some(selected) = CompactionLane::ALL.into_iter().find_map(|lane| {
                    select_compaction_inputs(
                        &sizes.iter().map(|size| split(*size)).collect::<Vec<_>>(),
                        lane,
                    )
                }) {
                    let merged = selected.iter().map(|index| sizes[*index]).sum();
                    selected.iter().rev().for_each(|index| {
                        sizes.remove(*index);
                    });
                    sizes.push(merged);
                }
                let total = sizes.iter().sum::<u64>();
                let excess = sizes
                    .len()
                    .saturating_sub(usize::try_from(total.div_ceil(TARGET_SPLIT_BYTES)).unwrap());
                assert!(
                    excess <= outstanding,
                    "{publication} B publications: {} splits of {total} B",
                    sizes.len()
                );
                most = most.max(sizes.len());
            }
            // The bound is reached: every tier fills up to the fan-in.
            assert!(
                most > 2 * (MIN_COMPACTION_FAN_IN - 1),
                "{publication}: {most}"
            );
        }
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

    /// However many runs build it, a batch is one split of one segment
    /// holding every document once, at its version, with its grams.
    #[tokio::test]
    async fn a_built_split_holds_every_document_in_one_segment() {
        let documents = (0..300_u64)
            .map(|entity_id| TextDocumentInput {
                entity_id,
                logical_version: entity_id + 1,
                text: format!("document {entity_id} body"),
            })
            .collect::<Vec<_>>();
        for runs in [1, 3, 400] {
            let built = build_split_in_runs(
                gram::Scheme::V1,
                documents.clone(),
                NonZeroUsize::new(runs).unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(built.split.pruning(), work::SplitPruning::Unavailable);
            assert_eq!(built.split.blob().size(), built.payload.len() as u64);
            let index = tantivy::Index::open(
                crate::search::text::open_split_directory_from_bytes(built.payload.to_vec())
                    .unwrap(),
            )
            .unwrap();
            let fields = crate::search::substring::split::SubstringSplitFields::of(
                &index.schema(),
                gram::Scheme::V1,
            )
            .unwrap();
            assert_eq!(index.searchable_segment_ids().unwrap().len(), 1, "{runs}");
            let searcher = index.reader().unwrap().searcher();
            let segment = &searcher.segment_readers()[0];
            let ids = segment.fast_fields().u64("entity_id").unwrap();
            let versions = segment.fast_fields().u64("logical_version").unwrap();
            let mut entities = (0..segment.max_doc())
                .map(|doc| (ids.first(doc).unwrap(), versions.first(doc).unwrap()))
                .collect::<Vec<_>>();
            entities.sort_unstable();
            assert_eq!(
                entities,
                (0..300).map(|id| (id, id + 1)).collect::<Vec<_>>(),
                "{runs}"
            );
            // Every document keeps its grams: the gram of a number only one
            // document holds finds exactly that document.
            for entity_id in [0_u64, 150, 299] {
                let text = format!("document {entity_id} body");
                let grams = gram::index_grams(&text);
                let unique = grams
                    .exact()
                    .iter()
                    .find(|code| {
                        documents
                            .iter()
                            .filter(|document| {
                                gram::index_grams(&document.text).exact().contains(code)
                            })
                            .count()
                            == 1
                    })
                    .copied();
                let Some(code) = unique else {
                    continue;
                };
                let hits = searcher
                    .search(
                        &tantivy::query::TermQuery::new(
                            tantivy::Term::from_field_u64(fields.gram_exact, code),
                            tantivy::schema::IndexRecordOption::Basic,
                        ),
                        &tantivy::collector::DocSetCollector,
                    )
                    .unwrap();
                assert_eq!(hits.len(), 1, "{runs} {entity_id}");
            }
        }
        assert!(build_split(gram::Scheme::V1, Vec::new())
            .await
            .unwrap()
            .is_none());
    }
}
