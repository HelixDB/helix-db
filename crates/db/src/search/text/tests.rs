use super::test_support::{
    create_ram_index, search_documents, search_reader, search_reader_candidates,
};
use super::*;
use crate::config::{TextAnalyzerKind, TextIndexDefinition};
use proptest::prelude::*;
use slatedb::object_store::memory::InMemory;
use std::sync::Arc;

#[test]
fn manifest_decoder_rejects_compatibility_and_inconsistent_shapes() {
    let manifest = TextIndexGenerationManifest::new_split(
        "fts:n:1:2",
        "gen-1",
        TextAnalyzerKind::Standard,
        false,
        TextSplitRef {
            blob: TextBlobRef {
                sha256: [7u8; 32],
                size_bytes: 42,
            },
            footer_offset: 10,
            footer_len: 12,
            hotcache_len: 0,
            total_size_bytes: 42,
        },
    );

    let mut unsupported = manifest.clone();
    unsupported.format_version = 1;
    assert!(
        decode_manifest_bytes(&serde_json::to_vec(&unsupported).unwrap())
            .unwrap_err()
            .to_string()
            .contains("unsupported text manifest format version")
    );

    let mut empty = manifest.clone();
    empty.splits.clear();
    assert!(decode_manifest_bytes(&serde_json::to_vec(&empty).unwrap()).is_err());

    let mut mismatched = manifest.clone();
    mismatched.splits[0].blob.sha256 = [8; 32];
    assert!(decode_manifest_bytes(&serde_json::to_vec(&mismatched).unwrap()).is_err());

    let mut missing_fields = serde_json::to_value(manifest).unwrap();
    let object = missing_fields.as_object_mut().unwrap();
    object.remove("format_version");
    object.remove("splits");
    assert!(decode_manifest_bytes(&serde_json::to_vec(&missing_fields).unwrap()).is_err());
}

#[test]
fn normalize_indexed_text_value_supports_strings_and_arrays() {
    assert_eq!(
        normalize_indexed_text_value(&PropertyValue::String("hello".into())).unwrap(),
        "hello"
    );
    assert_eq!(
        normalize_indexed_text_value(&PropertyValue::StringArray(vec![
            "hello".into(),
            "world".into(),
        ]))
        .unwrap(),
        "hello\nworld"
    );
    assert!(normalize_indexed_text_value(&PropertyValue::I64(1)).is_err());
}

#[test]
fn analyzer_selection_changes_query_matching() {
    let definition = TextIndexDefinition::new_node("Doc", "body")
        .expect("test text definition is valid")
        .with_analyzer(TextAnalyzerKind::StandardStemEn);
    let documents = vec![TextDocumentInput::new(1, "running runner".to_string())];
    let hits = search_documents(&definition, &documents, "run", 10).expect("search");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].entity_id, 1);
}

#[test]
fn restricted_collector_matches_exhaustive_filtered_bm25_and_refills_to_k() {
    let definition = TextIndexDefinition::new_node("Doc", "body").unwrap();
    let documents = [
        TextDocumentInput::new(1, "needle needle needle"),
        TextDocumentInput::new(2, "needle needle"),
        TextDocumentInput::new(3, "needle"),
        TextDocumentInput::new(4, "needle filler filler"),
        TextDocumentInput::new(5, "unrelated"),
    ];
    let (index, fields) = create_ram_index(&definition);
    populate_index(&index, fields, &documents).unwrap();
    let reader = build_reader(&index).unwrap();
    let candidates = Arc::new(RestrictedTextCandidates::from_ids([2, 3, 4, 4]).unwrap());
    let scope = TextSearchScope::restricted(Arc::clone(&candidates));

    let exhaustive = search_reader_candidates(
        &reader,
        fields,
        definition.analyzer(),
        "needle",
        documents.len(),
    )
    .unwrap();
    let oracle = exhaustive
        .into_iter()
        .filter(|hit| candidates.contains(hit.entity_id))
        .take(3)
        .collect::<Vec<_>>();
    let restricted = search_reader_candidates_with_statistics(
        &reader,
        fields,
        definition.analyzer(),
        "needle",
        3,
        None,
        &scope,
    )
    .unwrap();

    assert_eq!(restricted, oracle);
    assert_eq!(
        restricted
            .iter()
            .map(|hit| hit.entity_id)
            .collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn restricted_collector_property_matches_exhaustive_intersection_top_k(
        term_counts in prop::collection::vec(1_usize..8, 1..24),
        candidate_ids in prop::collection::vec(0_u64..32, 0..40),
        requested_k in 1_usize..16,
    ) {
        let definition = TextIndexDefinition::new_node("Doc", "body").unwrap();
        let documents = term_counts
            .iter()
            .enumerate()
            .map(|(entity_id, count)| {
                TextDocumentInput::new(
                    u64::try_from(entity_id).unwrap(),
                    std::iter::repeat_n("needle", *count).collect::<Vec<_>>().join(" "),
                )
            })
            .collect::<Vec<_>>();
        let (index, fields) = create_ram_index(&definition);
        populate_index(&index, fields, &documents).unwrap();
        let reader = build_reader(&index).unwrap();
        let candidates = Arc::new(
            RestrictedTextCandidates::from_ids(candidate_ids).unwrap(),
        );
        let scope = TextSearchScope::restricted(Arc::clone(&candidates));

        let oracle = search_reader_candidates(
            &reader,
            fields,
            definition.analyzer(),
            "needle",
            documents.len(),
        )
        .unwrap()
        .into_iter()
        .filter(|hit| candidates.contains(hit.entity_id))
        .take(requested_k)
        .collect::<Vec<_>>();
        let restricted = search_reader_candidates_with_statistics(
            &reader,
            fields,
            definition.analyzer(),
            "needle",
            requested_k,
            None,
            &scope,
        )
        .unwrap();

        prop_assert_eq!(restricted, oracle);
    }
}

/// Analyzes `text` as a text search analyzes pending documents.
fn pending_analysis(text: &str) -> Arc<IndexedTextAnalysis> {
    Arc::new(
        analyze_text_for_indexing(
            TextAnalyzerKind::Standard,
            text.to_string(),
            &mut TextAnalysisMemoryBudget::new(NonZeroU64::MAX),
        )
        .unwrap(),
    )
}

/// Statistics of `documents` plus `others` documents published beside
/// them, holding `other_tokens` tokens and each analyzed term
/// `other_frequency` times.
fn corpus_statistics(
    documents: &[(u64, Arc<IndexedTextAnalysis>)],
    others: u64,
    other_tokens: u64,
    other_frequency: u64,
) -> crate::index_lifecycle::text::statistics::TextBm25Statistics {
    let mut frequencies = BTreeMap::<Bytes, u64>::new();
    documents
        .iter()
        .flat_map(|(_, analysis)| &analysis.statistics.unique_terms)
        .for_each(|term| *frequencies.entry(term.clone()).or_default() += 1);
    frequencies
        .values_mut()
        .for_each(|frequency| *frequency += other_frequency.min(others));
    crate::index_lifecycle::text::statistics::TextBm25Statistics::for_benchmark(
        documents.len() as u64 + others,
        documents
            .iter()
            .map(|(_, analysis)| analysis.statistics.token_count)
            .sum::<u64>()
            + other_tokens,
        frequencies,
    )
}

/// What a Tantivy index of `documents`, built as publication builds a
/// split, answers for the same statistics and scope.
fn indexed_hits(
    documents: &[(u64, Arc<IndexedTextAnalysis>)],
    query: &str,
    k: usize,
    statistics: &crate::index_lifecycle::text::statistics::TextBm25Statistics,
    scope: &TextSearchScope,
) -> Vec<TextSearchHit> {
    let definition = TextIndexDefinition::new_node("Doc", "body").unwrap();
    let (index, fields) = create_ram_index(&definition);
    populate_analyzed_index(
        &index,
        fields,
        documents
            .iter()
            .map(|(entity_id, analysis)| AnalyzedTextDocumentInput {
                entity_id: *entity_id,
                logical_version: 0,
                analyzed: (**analysis).clone(),
            })
            .collect(),
    )
    .unwrap();
    let reader = build_reader(&index).unwrap();
    search_reader_candidates_with_statistics(
        &reader,
        fields,
        definition.analyzer(),
        query,
        k,
        Some(statistics),
        scope,
    )
    .unwrap()
    .into_iter()
    .map(|candidate| TextSearchHit {
        entity_id: candidate.entity_id,
        score: candidate.score,
    })
    .collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Scoring pending analyses in place answers exactly what indexing
    /// them answers, to the bit, for queries of up to two terms: field
    /// norms past Tantivy's lossless range, repeated terms, documents
    /// matching nothing or holding no token, ties, restricted scopes,
    /// and corpus statistics beyond the pending documents.
    #[test]
    fn pending_documents_score_exactly_as_an_index_of_them(
        bodies in prop::collection::vec(prop::collection::vec(0_usize..5, 0..120), 1..24),
        query in prop::collection::vec(0_usize..6, 1..3),
        restricted in prop::option::of(prop::collection::vec(0_u64..80, 0..40)),
        published in (0_u64..1_000, 0_u64..50_000, 0_u64..1_000),
        k in 1_usize..30,
    ) {
        const WORDS: [&str; 6] = ["alpha", "beta", "gamma", "delta", "epsilon", "missing"];
        let (others, other_tokens, other_frequency) = published;
        let documents = bodies
            .iter()
            .enumerate()
            .map(|(ordinal, words)| {
                let text = words.iter().map(|word| WORDS[*word]).collect::<Vec<_>>();
                (ordinal as u64 * 3 + 1, pending_analysis(&text.join(" ")))
            })
            .collect::<Vec<_>>();
        let statistics = corpus_statistics(&documents, others, other_tokens, other_frequency);
        let query = query.iter().map(|word| WORDS[*word]).collect::<Vec<_>>().join(" ");
        let scope = restricted.map_or(TextSearchScope::Unrestricted, |ids| {
            TextSearchScope::restricted(Arc::new(RestrictedTextCandidates::from_ids(ids).unwrap()))
        });
        let definition = TextIndexDefinition::new_node("Doc", "body").unwrap();
        // The caller passes only documents in scope.
        let in_scope = documents
            .iter()
            .filter(|(id, _)| scope.candidates().is_none_or(|ids| ids.contains(*id)))
            .cloned()
            .collect::<Vec<_>>();
        let scored = search_pending_documents(
            &definition,
            &in_scope,
            NonZeroU64::MAX,
            &query,
            k,
            &statistics,
            || Ok(()),
        )
        .unwrap();
        prop_assert_eq!(scored, indexed_hits(&documents, &query, k, &statistics, &scope));
    }
}

/// Past two matching terms only the float sum order may differ from an
/// index's, never the hits or more than rounding.
#[test]
fn pending_documents_matching_many_terms_score_within_rounding_of_an_index() {
    let documents = (0..40_u64)
        .map(|id| {
            let filler = "epsilon ".repeat(usize::try_from(id).unwrap());
            (
                id,
                pending_analysis(&format!("alpha beta gamma delta {filler}")),
            )
        })
        .collect::<Vec<_>>();
    let statistics = corpus_statistics(&documents, 100, 4_000, 7);
    let query = "delta gamma beta alpha epsilon";
    let definition = TextIndexDefinition::new_node("Doc", "body").unwrap();
    let by_id = |mut hits: Vec<TextSearchHit>| {
        hits.sort_by_key(|hit| hit.entity_id);
        hits
    };
    let scored = by_id(
        search_pending_documents(
            &definition,
            &documents,
            NonZeroU64::MAX,
            query,
            documents.len(),
            &statistics,
            || Ok(()),
        )
        .unwrap(),
    );
    let indexed = by_id(indexed_hits(
        &documents,
        query,
        documents.len(),
        &statistics,
        &TextSearchScope::Unrestricted,
    ));
    assert_eq!(scored.len(), documents.len());
    for (scored, indexed) in scored.iter().zip(&indexed) {
        assert_eq!(scored.entity_id, indexed.entity_id);
        assert!(
            (scored.score - indexed.score).abs() <= indexed.score * 4.0 * f32::EPSILON,
            "{scored:?} vs {indexed:?}"
        );
    }
}

/// Ties keep the lowest entity IDs; a zero `k` or a query without terms
/// finds nothing; documents charged past the bound their selection was
/// sized to are an invariant violation, not a result.
#[test]
fn pending_document_scoring_ranks_ties_and_rejects_impossible_input() {
    let definition = TextIndexDefinition::new_node("Doc", "body").unwrap();
    let documents = [9_u64, 4, 7, 1, 5]
        .map(|id| (id, pending_analysis("alpha beta")))
        .to_vec();
    let statistics = corpus_statistics(&documents, 0, 0, 0);
    let search = |query: &str, k: usize, limit: u64| {
        search_pending_documents(
            &definition,
            &documents,
            NonZeroU64::new(limit).unwrap(),
            query,
            k,
            &statistics,
            || Ok(()),
        )
    };
    let charged = documents
        .iter()
        .map(|(_, analysis)| analysis.retained_bytes())
        .sum::<u64>();
    let top = search("alpha", 3, charged).unwrap();
    assert_eq!(
        top.iter().map(|hit| hit.entity_id).collect::<Vec<_>>(),
        [1, 4, 5]
    );
    assert_eq!(
        top,
        indexed_hits(
            &documents,
            "alpha",
            3,
            &statistics,
            &TextSearchScope::Unrestricted
        )
    );
    assert!(search("alpha", 0, charged).unwrap().is_empty());
    assert!(search("!! ??", 3, charged).unwrap().is_empty());
    assert!(matches!(
        search("alpha", 3, charged - 1),
        Err(HelixDbError::InvariantViolation(_))
    ));
}

/// Scoring in steps keeps exactly the `k` best of every document, ties
/// across steps included, and checks before each step, stopping with
/// the check's error.
#[test]
fn pending_document_scoring_keeps_the_k_best_across_steps_and_checks_each() {
    let definition = TextIndexDefinition::new_node("Doc", "body").unwrap();
    let count = 2 * PENDING_SCORE_CHUNK as u64 + 5;
    // Field norms repeat every seven documents, so scores tie across
    // steps; every fifth document matches nothing.
    let documents = (0..count)
        .map(|id| {
            let body = if id % 5 == 0 {
                "other".to_string()
            } else {
                format!("alpha {}", "beta ".repeat(usize::try_from(id % 7).unwrap()))
            };
            (count - id, pending_analysis(&body))
        })
        .collect::<Vec<_>>();
    let statistics = corpus_statistics(&documents, 0, 0, 0);
    for k in [1, 10, PENDING_SCORE_CHUNK + 1, count as usize] {
        let mut checks = 0;
        let scored = search_pending_documents(
            &definition,
            &documents,
            NonZeroU64::MAX,
            "alpha",
            k,
            &statistics,
            || {
                checks += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(checks, 3, "k {k}");
        assert_eq!(
            scored,
            indexed_hits(
                &documents,
                "alpha",
                k,
                &statistics,
                &TextSearchScope::Unrestricted
            ),
            "k {k}"
        );
    }
    let mut checks = 0;
    let error = search_pending_documents(
        &definition,
        &documents,
        NonZeroU64::MAX,
        "alpha",
        10,
        &statistics,
        || {
            checks += 1;
            if checks == 2 {
                return Err(HelixDbError::QueryDeadlineExceeded);
            }
            Ok(())
        },
    )
    .expect_err("a failed check stops scoring");
    assert!(matches!(error, HelixDbError::QueryDeadlineExceeded));
    assert_eq!(checks, 2);
}

#[test]
fn unpublished_split_binds_payload_to_its_content_addressed_reference() {
    let definition =
        TextIndexDefinition::new_node("Doc", "body").expect("test text definition is valid");
    let documents = vec![TextDocumentInput::new(7, "bounded lifecycle split")];

    let unpublished = build_documents_as_split(&definition, &documents)
        .expect("build split")
        .expect("non-empty documents produce a split");
    let (payload, split, pruning) = unpublished.into_parts();
    let expected_hash: [u8; 32] = Sha256::digest(&payload).into();
    let expected_size = u64::try_from(payload.len()).unwrap();

    assert_eq!(split.blob.sha256, expected_hash);
    assert_eq!(split.blob.size_bytes, expected_size);
    assert_eq!(split.total_size_bytes, expected_size);
    assert!(pruning.may_match_any([b"bounded".as_slice()]));
    assert!(build_documents_as_split(&definition, &[])
        .expect("empty split build")
        .is_none());
}

/// Worst-case one-document splits stay within the bound admission charges.
///
/// Long distinct terms that share a stem in pairs keep the block index
/// from shortening its keys, random two-byte and case-expanding characters
/// resist compression and grow when lowercased, and many short or
/// repeated terms stress postings, positions, and the fixed layout. Each
/// regime's ratio of split to charge depends on its term shape, not its
/// term count, so a few stems of each shape reach it.
#[test]
fn single_document_splits_stay_within_the_analysis_bound() {
    let mut state = 7_u64;
    let mut random = |alphabet: &[char], len: usize| {
        (0..len)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                alphabet[usize::try_from(state >> 33).unwrap() % alphabet.len()]
            })
            .collect::<String>()
    };
    let printable = ('!'..='~').collect::<Vec<_>>();
    let two_byte = ('\u{100}'..='\u{7FF}')
        .filter(|character| !character.is_whitespace())
        .collect::<Vec<_>>();
    let expanding = ['\u{130}', '\u{23A}', '\u{23E}'];
    let mut paired = |alphabet: &[char], stems: usize, len: usize| {
        (0..stems)
            .map(|_| random(alphabet, len))
            .flat_map(|stem| [format!("{stem}0 "), format!("{stem}1 ")])
            .collect::<String>()
    };
    let documents = [
        "a".to_string(),
        " ".to_string(),
        "x".repeat(MAX_TOKEN_LEN + 1),
        paired(&two_byte, 3, 30_000),
        paired(&two_byte, 10, 4_000),
        paired(&expanding, 10, 4_000),
        paired(&printable, 50, 1_000),
        paired(&printable, 2_000, 3),
        "a ".repeat(20_000),
        (0..20_000)
            .map(|index| format!("t{} ", (index * 7_919) % 4_000))
            .collect(),
    ];
    let mut worst = 0.0_f64;
    for analyzer in [
        TextAnalyzerKind::Standard,
        TextAnalyzerKind::StandardStemEn,
        TextAnalyzerKind::WhitespaceLowercase,
    ] {
        for text in &documents {
            // Analysis does not depend on positions, so each document is
            // analyzed once per analyzer.
            let (_, totals) = analyze_text_within_budget(
                analyzer,
                text,
                &mut TextAnalysisMemoryBudget::new(NonZeroU64::MAX),
            )
            .expect("an unbounded budget admits every document");
            let analyzed = analyze_text_for_indexing(
                analyzer,
                text.clone(),
                &mut TextAnalysisMemoryBudget::new(NonZeroU64::MAX),
            )
            .expect("an unbounded budget admits every document");
            for positions in [false, true] {
                let definition = TextIndexDefinition::new_node("Doc", "body")
                    .expect("test text definition is valid")
                    .with_analyzer(analyzer)
                    .with_positions_enabled(positions);
                let (payload, _, _) = build_analyzed_documents_as_split(
                    &definition,
                    vec![AnalyzedTextDocumentInput {
                        entity_id: u64::MAX,
                        logical_version: u64::MAX,
                        analyzed: analyzed.clone(),
                    }],
                )
                .expect("build one-document split")
                .expect("one document produces a split")
                .into_parts();
                let split = u64::try_from(payload.len()).unwrap();
                assert!(
                    split <= single_document_split_bytes(totals.analysis_bytes),
                    "{analyzer:?} positions={positions}: {split} bytes for {totals:?}"
                );
                worst = worst.max(
                    split.saturating_sub(SINGLE_DOCUMENT_SPLIT_OVERHEAD) as f64
                        / totals.analysis_bytes.max(1) as f64,
                );
            }
        }
    }
    // The stem pairs reach the adversarial regime the bound must cover.
    assert!(worst > 0.5, "{worst}");
}

#[test]
fn foreground_analyzed_split_preserves_format_and_search_semantics() {
    let definition = TextIndexDefinition::new_node("Doc", "body")
        .expect("test text definition is valid")
        .with_analyzer(TextAnalyzerKind::StandardStemEn)
        .with_positions_enabled(true);
    let documents = [
        TextDocumentInput::new(7, "Running runners bounded lifecycle split")
            .with_logical_version(3),
        TextDocumentInput::new(9, "Unrelated document").with_logical_version(4),
    ];
    let mut analysis_budget = TextAnalysisMemoryBudget::new(NonZeroU64::new(u64::MAX).unwrap());
    let analyzed = documents
        .iter()
        .map(|document| {
            Ok(AnalyzedTextDocumentInput {
                entity_id: document.entity_id,
                logical_version: document.logical_version,
                analyzed: analyze_text_for_indexing(
                    definition.analyzer(),
                    document.text.clone(),
                    &mut analysis_budget,
                )?,
            })
        })
        .collect::<Result<Vec<_>, HelixDbError>>()
        .expect("foreground analysis stays within its memory budget");

    let unpublished = build_analyzed_documents_as_split(&definition, analyzed)
        .expect("build analyzed split")
        .expect("non-empty analyzed documents produce a split");
    let (payload, split, pruning) = unpublished.into_parts();
    assert!(pruning.may_match_any([b"run".as_slice()]));

    let tempdir = tempfile::tempdir().expect("create split directory");
    let path = tempdir.path().join("foreground.split");
    std::fs::write(&path, &payload).expect("persist exact foreground payload");
    validate_split_bundle_file(&path, &split).expect("validate deployed split layout");

    let directory = open_split_directory_from_file(&path).expect("open split directory");
    let index = Index::open(directory).expect("open foreground Tantivy index");
    register_analyzers(&index, definition.analyzer());
    let (_, fields) = build_schema(definition.analyzer(), definition.positions_enabled());
    for query in ["run", "runner", "bounded lifecycle"] {
        let expected = search_documents(&definition, &documents, query, 10)
            .expect("search disk-independent baseline")
            .into_iter()
            .map(|hit| hit.entity_id)
            .collect::<Vec<_>>();
        let actual = search_reader(
            &build_reader(&index).unwrap(),
            fields,
            definition.analyzer(),
            query,
            10,
        )
        .expect("search analyzed split")
        .into_iter()
        .map(|hit| hit.entity_id)
        .collect::<Vec<_>>();
        assert_eq!(actual, expected, "query '{query}' changed semantics");
    }
    assert!(build_analyzed_documents_as_split(&definition, Vec::new())
        .expect("empty analyzed split build")
        .is_none());
}

#[tokio::test]
async fn reopened_persisted_split_preserves_all_document_tokens() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let definition =
        TextIndexDefinition::new_node("Doc", "body").expect("test text definition is valid");
    let documents = vec![
        TextDocumentInput::new(0, "helix staging fts prealpha20260417T170219"),
        TextDocumentInput::new(1, "helix staging fts prebeta20260417T170219"),
        TextDocumentInput::new(1000, "helix staging fts postgamma20260417T170219"),
    ];

    let split = persist_documents_as_split(&store, "db", &definition, &documents)
        .await
        .expect("persist split")
        .expect("non-empty documents produce a split");
    let index = open_remote_split_index(&store, "db", &split)
        .await
        .expect("reopen split");
    register_analyzers(&index, definition.analyzer());
    let fields = lookup_schema_fields(&index.schema()).expect("split schema has its fields");
    let reader = build_reader(&index).expect("split reader builds");

    for query in [
        "helix",
        "staging",
        "fts",
        "postgamma20260417T170219",
        "helix staging fts",
    ] {
        warm_searcher(&reader, fields, definition.analyzer(), query)
            .await
            .unwrap_or_else(|err| panic!("warming '{query}' failed: {err}"));
        let hits = search_reader(&reader, fields, definition.analyzer(), query, 10)
            .unwrap_or_else(|err| panic!("search '{query}' failed: {err}"));
        let ids = hits
            .into_iter()
            .map(|hit| hit.entity_id)
            .collect::<Vec<_>>();
        assert_eq!(
            ids.len(),
            3.min(if query.starts_with("postgamma") { 1 } else { 3 })
        );
        if query.starts_with("postgamma") {
            assert_eq!(ids, vec![1000]);
        } else {
            assert_eq!(
                ids,
                vec![0, 1, 1000],
                "query '{query}' should see every doc"
            );
        }
    }
}

#[test]
fn foreground_analysis_rejects_short_token_expansion_before_exceeding_memory_budget() {
    let limit = NonZeroU64::new(512).unwrap();
    let mut budget = TextAnalysisMemoryBudget::new(limit);
    let error = analyze_text_for_indexing(
        TextAnalyzerKind::WhitespaceLowercase,
        "a ".repeat(128),
        &mut budget,
    )
    .expect_err("short-token expansion exceeds retained-memory policy");

    assert!(matches!(
        error,
        HelixDbError::ActiveTextMutationLimitExceeded {
            resource: crate::error::ActiveTextMutationResource::AnalysisBytes,
            observed,
            limit: 512,
        } if observed > limit.get()
    ));
    assert!(budget.used() <= limit.get());
}

const ANALYZERS: [TextAnalyzerKind; 3] = [
    TextAnalyzerKind::Standard,
    TextAnalyzerKind::StandardStemEn,
    TextAnalyzerKind::WhitespaceLowercase,
];

/// Words that exercise every English stemmer rewrite and exception.
const STEMMER_WORDS: &str = "caresses ponies ties cries gas this eed agreed feed \
        plastered bled motoring sing conflated troubled sized hopping tanned falling \
        hissing fizzed failing filing happy sky relational conditional rational valenci \
        hesitanci digitizer conformabli radicalli differentli vileli analogousli \
        vietnamization predication operator feudalism decisiveness hopefulness \
        callousness formaliti sensitiviti sensibiliti fruitfulli lessli archaeologi \
        triplicate formative formalize electriciti electrical hopeful goodness revival \
        allowance inference airliner gyroscopic adjustable defensible irritant \
        replacement adjustment dependent adoption homologou communism activate \
        angulariti homologous effective bowdlerize probate rate cease skis skies dying \
        lying tying idly gently ugly early only singly news howe atlas cosmos bias andes \
        inning outing canning herring earring proceed exceed succeed generously arsenal \
        communal generate yying sayings";

fn sizing_corpus() -> Vec<String> {
    vec![
        String::new(),
        "!!! ???".to_string(),
        "Hello, happy tax payer!".to_string(),
        "a a a b b c".to_string(),
        "Ünïcödé İstanbul ΣΊΣΥΦΟΣ Ⱥ ǅ ß".to_string(),
        "x".repeat(70_000),
        STEMMER_WORDS.to_string(),
    ]
}

/// Budgeted sizing counts exactly what indexing analysis retains and
/// charges, and both reject one byte below that charge identically.
#[test]
fn budgeted_sizing_matches_indexing_analysis_exactly() {
    for analyzer in ANALYZERS {
        for text in sizing_corpus() {
            let indexed = analyze_text_for_indexing(
                analyzer,
                text.clone(),
                &mut TextAnalysisMemoryBudget::new(NonZeroU64::MAX),
            )
            .unwrap();
            let (statistics, totals) = analyze_text_within_budget(
                analyzer,
                &text,
                &mut TextAnalysisMemoryBudget::new(NonZeroU64::MAX),
            )
            .unwrap();
            assert_eq!(&statistics, indexed.statistics());
            assert_eq!(statistics, analyze_text(analyzer, &text));
            assert_eq!(totals.analysis_bytes, indexed.retained_bytes());
            assert_eq!(totals.text_bytes, text.len() as u64);
            assert_eq!(totals.unique_terms, statistics.unique_terms.len() as u64);
            assert_eq!(
                totals.unique_term_bytes,
                statistics
                    .unique_terms
                    .iter()
                    .map(|term| term.len() as u64)
                    .sum::<u64>()
            );
            let Some(short) = NonZeroU64::new(totals.analysis_bytes.saturating_sub(1)) else {
                continue;
            };
            analyze_text_within_budget(
                analyzer,
                &text,
                &mut TextAnalysisMemoryBudget::new(NonZeroU64::new(totals.analysis_bytes).unwrap()),
            )
            .expect("the exact charge is admitted");
            let sized = analyze_text_within_budget(
                analyzer,
                &text,
                &mut TextAnalysisMemoryBudget::new(short),
            )
            .map(drop)
            .unwrap_err();
            let full = analyze_text_for_indexing(
                analyzer,
                text.clone(),
                &mut TextAnalysisMemoryBudget::new(short),
            )
            .map(drop)
            .unwrap_err();
            assert_eq!(sized.to_string(), full.to_string(), "{analyzer:?}");
        }
    }
}

/// The ASCII bound covers every analyzer, stemming included, and is
/// refused for text whose lowercase forms can grow.
#[test]
fn ascii_bound_covers_every_analyzer_or_is_refused() {
    for text in sizing_corpus() {
        let Some(bound) = TextAnalysisTotals::ascii_bound(&text) else {
            assert!(!text.is_ascii());
            continue;
        };
        for analyzer in ANALYZERS {
            let (_, exact) = analyze_text_within_budget(
                analyzer,
                &text,
                &mut TextAnalysisMemoryBudget::new(NonZeroU64::MAX),
            )
            .unwrap();
            assert!(exact.analysis_bytes <= bound.analysis_bytes, "{analyzer:?}");
            assert_eq!(exact.text_bytes, bound.text_bytes);
            assert!(exact.unique_terms <= bound.unique_terms, "{analyzer:?}");
            assert!(
                exact.unique_term_bytes <= bound.unique_term_bytes,
                "{analyzer:?}"
            );
        }
    }
    // Stemming never lengthens a word, so no stem outgrows its source.
    for word in STEMMER_WORDS.split_whitespace() {
        let stems = analyze_text(TextAnalyzerKind::StandardStemEn, word).unique_terms;
        assert!(stems.iter().all(|stem| stem.len() <= word.len()), "{word}");
    }
}

proptest! {
    #[test]
    fn ascii_bound_never_undercounts(text in "[ -~]{0,160}") {
        let bound = TextAnalysisTotals::ascii_bound(&text).unwrap();
        for analyzer in ANALYZERS {
            let (_, exact) = analyze_text_within_budget(
                analyzer,
                &text,
                &mut TextAnalysisMemoryBudget::new(NonZeroU64::MAX),
            )
            .unwrap();
            prop_assert!(exact.analysis_bytes <= bound.analysis_bytes);
            prop_assert!(exact.unique_terms <= bound.unique_terms);
            prop_assert!(exact.unique_term_bytes <= bound.unique_term_bytes);
        }
    }
}

#[tokio::test]
async fn blob_uploads_are_idempotent_and_content_addressed() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let referenced = upload_blob(&store, "/source/", b"referenced")
        .await
        .unwrap();
    let duplicate = upload_blob(&store, "source", b"referenced").await.unwrap();
    upload_blob(&store, "source", b"unreferenced")
        .await
        .unwrap();
    assert_eq!(referenced, duplicate);
    assert_eq!(list_blob_hashes(&store, "source").await.unwrap().len(), 2);
    assert!(store
        .head(&blob_object_store_path("source", referenced.sha256))
        .await
        .is_ok());
    assert_eq!(sha256_hex([0xab; 32]), "ab".repeat(32));
}

#[test]
fn indexed_text_and_tenant_values_normalize_or_are_refused() {
    assert!(normalize_indexed_text_value(&PropertyValue::Null).is_err());
    assert!(normalize_indexed_text_value(&PropertyValue::Bool(true)).is_err());
    assert!(normalize_tenant_value(&PropertyValue::Null).is_none());
    assert!(normalize_tenant_value(&PropertyValue::String("tenant-a".into())).is_some());
}

#[test]
fn empty_inputs_and_required_schema_have_explicit_search_contracts() {
    assert!(decode_live_state_bytes(b"not-json").is_err());

    let empty_schema = Schema::builder().build();
    assert!(lookup_schema_fields(&empty_schema).is_err());
    let mut entity_only = Schema::builder();
    entity_only.add_u64_field(ENTITY_ID_FIELD_NAME, NumericOptions::default());
    assert!(lookup_schema_fields(&entity_only.build()).is_err());
}
