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
    let body = || SubstringSource::Property(IndexComponent::try_new("property", "body").unwrap());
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
            crate::search::text::open_split_directory_from_bytes(built.payload.to_vec()).unwrap(),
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
                        .filter(|document| gram::index_grams(&document.text).exact().contains(code))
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
