use super::*;

fn nz(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).unwrap()
}

fn nzu(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).unwrap()
}

fn batch() -> SearchIndexBatchLimits {
    SearchIndexBatchLimits::try_new(nzu(8), nz(100), nz(20), nz(80), nz(60)).unwrap()
}

fn artifacts(bytes: u64) -> TextBuildArtifactLimits {
    TextBuildArtifactLimits::new(nzu(4), nz(bytes))
}

fn compaction(manifest: u64) -> TextBackfillCompactionLimits {
    TextBackfillCompactionLimits::new(nzu(2), nz(100), nz(100), nz(100), nz(manifest))
}

#[test]
fn defaults_are_positive_consistent_and_evidence_starting_points() {
    let limits = SearchIndexBackfillLimits::default();
    assert_eq!(limits.batch().max_entities().get(), 512);
    assert_eq!(limits.batch().max_input_bytes().get(), 8 * 1024 * 1024);
    assert_eq!(limits.batch().max_output_operations().get(), 32_768);
    assert_eq!(limits.batch().max_output_bytes().get(), 8 * 1024 * 1024);
    assert_eq!(limits.edge_property_read_batch(), NonZeroUsize::MIN);
    assert_eq!(
        limits.vector_build_cache_bytes(),
        default_vector_build_cache_bytes(crate::config::host_memory::memory_ceiling_bytes())
    );
    assert_eq!(limits.text_batch().max_entities().get(), 4_096);
    assert_eq!(
        limits.text_batch().max_input_bytes().get(),
        32 * 1024 * 1024
    );
    assert_eq!(limits.text_batch().max_output_operations().get(), 262_144);
    assert_eq!(
        limits.text_batch().max_output_bytes().get(),
        32 * 1024 * 1024
    );
    assert!(limits.text_artifacts().max_bytes() <= limits.text_batch().max_output_bytes());
    assert!(
        limits.text_compaction().max_manifest_bytes() <= limits.text_batch().max_output_bytes()
    );
    assert_eq!(
        limits.active_text_mutation().max_input_bytes(),
        limits.text_compaction().max_input_bytes()
    );
    assert_eq!(
        limits.active_text_mutation().max_output_bytes(),
        limits.text_batch().max_output_bytes()
    );
    assert_eq!(
        limits.active_text_mutation().max_batch_input_bytes(),
        limits.text_batch().max_input_bytes()
    );
}

/// Text takes its own batch; until one is given, it shares the vector
/// batch, and a text batch is validated like the shared one.
#[test]
fn a_text_batch_replaces_only_the_text_limits_and_is_validated() {
    let shared =
        SearchIndexBatchLimits::try_new(nzu(7), nz(1 << 20), nz(4096), nz(8 << 20), nz(1)).unwrap();
    let limits = SearchIndexBackfillLimits::try_new(
        shared,
        nzu(1),
        artifacts(1),
        SearchIndexBackfillLimits::default().text_compaction(),
    )
    .unwrap();
    assert_eq!(limits.text_batch(), shared);
    assert_eq!(limits.active_text_mutation().max_entities(), nzu(7));

    let text = SearchIndexBatchLimits::try_new(nzu(9), nz(2 << 20), nz(8192), nz(16 << 20), nz(1))
        .unwrap();
    let limits = limits.try_with_text_batch(text).unwrap();
    assert_eq!((limits.batch(), limits.text_batch()), (shared, text));
    assert_eq!(limits.active_text_mutation().max_entities(), nzu(9));
    assert_eq!(
        limits.active_text_mutation().max_output_bytes(),
        nz(16 << 20)
    );

    // The default manifest page (4 MiB) cannot fit a 1 MiB text transaction.
    let small =
        SearchIndexBatchLimits::try_new(nzu(9), nz(1 << 20), nz(8192), nz(1 << 20), nz(1)).unwrap();
    assert!(matches!(
        limits.try_with_text_batch(small),
        Err(SearchIndexBackfillLimitError::ManifestExceedsTransactionBytes { .. })
    ));
    // One operation cannot admit the smallest document.
    let starved =
        SearchIndexBatchLimits::try_new(nzu(9), nz(2 << 20), nz(1), nz(16 << 20), nz(1)).unwrap();
    assert!(matches!(
        limits.try_with_text_batch(starved),
        Err(SearchIndexBackfillLimitError::TextDocumentAllowanceTooSmall { .. })
    ));
}

/// A policy with exactly these per-document inputs to the text allowances.
fn document_policy(
    operations: u64,
    output: u64,
    input: u64,
    page: u64,
    split: u64,
) -> Result<SearchIndexBackfillLimits, SearchIndexBackfillLimitError> {
    SearchIndexBackfillLimits::try_new(
        SearchIndexBatchLimits::try_new(nzu(1), nz(1), nz(operations), nz(output), nz(1)).unwrap(),
        nzu(1),
        artifacts(1),
        TextBackfillCompactionLimits::new(nzu(1), nz(input), nz(1), nz(split), nz(page)),
    )
}

#[test]
fn every_policy_admits_the_smallest_one_term_document_at_the_exact_boundary() {
    use crate::error::ActiveTextMutationResource;
    let smallest = crate::index_lifecycle::text::active_batch::TextDocumentFootprint::SMALLEST;
    let split = crate::search::text::single_document_split_bytes(smallest.analysis_bytes());
    let page = smallest.single_split_page_bytes();
    let operations = 2 * smallest.output_operations();
    let output = page + 2 * smallest.output_bytes();
    // The retained split needs more input than the input share, so the
    // share's own boundary reserves pages that take up the difference.
    let wide_page = (split - 2 * smallest.input_bytes()).div_ceil(2);
    let wide_output = wide_page + 2 * smallest.output_bytes();
    let share_input = 2 * wide_page + 2 * smallest.input_bytes();
    document_policy(operations, output, split, page, split)
        .expect("allowances equal to the smallest document's footprint admit it");
    document_policy(operations, wide_output, share_input, wide_page, split)
        .expect("an input share equal to the smallest document's input admits it");
    for (policy, resource, required) in [
        (
            document_policy(operations - 1, output, split, page, split),
            ActiveTextMutationResource::OutputOperations,
            smallest.output_operations(),
        ),
        (
            document_policy(operations, output - 1, split, page, split),
            ActiveTextMutationResource::OutputBytes,
            smallest.output_bytes(),
        ),
        (
            document_policy(operations, output, split, page - 1, split),
            ActiveTextMutationResource::ManifestPageBytes,
            page,
        ),
        (
            document_policy(operations, output, split, page, split - 1),
            ActiveTextMutationResource::SplitBytes,
            split,
        ),
        (
            document_policy(operations, output, split - 1, page, split),
            ActiveTextMutationResource::RetainedSplitBytes,
            split,
        ),
        (
            document_policy(operations, wide_output, share_input - 1, wide_page, split),
            ActiveTextMutationResource::InputBytes,
            smallest.input_bytes(),
        ),
    ] {
        assert_eq!(
            policy,
            Err(
                SearchIndexBackfillLimitError::TextDocumentAllowanceTooSmall {
                    resource,
                    required,
                    allowance: required - 1,
                }
            )
        );
    }
}

#[test]
fn manifest_pages_filling_a_budget_leave_documents_no_share() {
    use crate::error::ActiveTextMutationResource;
    let defaults = SearchIndexBackfillLimits::default();
    let compaction = defaults.text_compaction();
    let with = |input: u64, manifest: u64| {
        SearchIndexBackfillLimits::try_new(
            defaults.batch(),
            NonZeroUsize::MIN,
            defaults.text_artifacts(),
            TextBackfillCompactionLimits::new(
                compaction.max_fan_in(),
                nz(input),
                compaction.max_temporary_disk_bytes(),
                compaction.max_output_blob_bytes(),
                nz(manifest),
            ),
        )
    };
    let output = defaults.batch().max_output_bytes().get();
    assert!(matches!(
        with(compaction.max_input_bytes().get(), output),
        Err(
            SearchIndexBackfillLimitError::TextDocumentAllowanceTooSmall {
                resource: ActiveTextMutationResource::OutputBytes,
                allowance: 0,
                ..
            }
        )
    ));
    assert!(matches!(
        with(8 * 1024 * 1024, 4 * 1024 * 1024),
        Err(
            SearchIndexBackfillLimitError::TextDocumentAllowanceTooSmall {
                resource: ActiveTextMutationResource::InputBytes,
                allowance: 0,
                ..
            }
        )
    ));
}

#[test]
fn vector_build_cache_default_is_an_eighth_of_the_memory_ceiling() {
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;
    for (ceiling, expected) in [
        (Some(0), 64 * MIB),
        (Some(512 * MIB), 64 * MIB),
        (Some(2 * GIB), 256 * MIB),
        (Some(3 * GIB), 384 * MIB),
        (Some(16 * GIB), 2 * GIB),
        (Some(123 * GIB), 15 * GIB + 384 * MIB),
        (Some(256 * GIB), 32 * GIB),
        (Some(u64::MAX), u64::MAX / 8),
        (None, 256 * MIB),
    ] {
        assert_eq!(
            default_vector_build_cache_bytes(ceiling).get(),
            expected,
            "{ceiling:?}"
        );
    }
}

#[test]
fn contradictory_limits_fail_before_backfill_work() {
    assert!(matches!(
        SearchIndexBatchLimits::try_new(nzu(1), nz(1), nz(1), nz(10), nz(11)),
        Err(SearchIndexBackfillLimitError::SingleVectorExceedsTransactionBytes { .. })
    ));
    assert!(matches!(
        SearchIndexBackfillLimits::try_new(batch(), nzu(2), artifacts(20), compaction(20)),
        Err(SearchIndexBackfillLimitError::EdgeReadIsNotByteBounded { .. })
    ));
    assert!(matches!(
        SearchIndexBackfillLimits::try_new(batch(), nzu(1), artifacts(81), compaction(20)),
        Err(SearchIndexBackfillLimitError::ArtifactPageExceedsTransactionBytes { .. })
    ));
    assert!(matches!(
        SearchIndexBackfillLimits::try_new(batch(), nzu(1), artifacts(20), compaction(81)),
        Err(SearchIndexBackfillLimitError::ManifestExceedsTransactionBytes { .. })
    ));
}

/// A split ceiling no document's split fits would admit writes that
/// block publication forever, so validation rejects it.
#[test]
fn split_ceilings_below_the_smallest_document_split_are_rejected() {
    let defaults = SearchIndexBackfillLimits::default();
    let compaction = defaults.text_compaction();
    assert_eq!(
        SearchIndexBackfillLimits::try_new(
            defaults.batch(),
            NonZeroUsize::MIN,
            defaults.text_artifacts(),
            TextBackfillCompactionLimits::new(
                compaction.max_fan_in(),
                compaction.max_input_bytes(),
                compaction.max_temporary_disk_bytes(),
                NonZeroU64::MIN,
                compaction.max_manifest_bytes(),
            ),
        ),
        Err(
            SearchIndexBackfillLimitError::TextDocumentAllowanceTooSmall {
                resource: crate::error::ActiveTextMutationResource::SplitBytes,
                required: crate::search::text::single_document_split_bytes(
                    crate::index_lifecycle::text::active_batch::TextDocumentFootprint::SMALLEST
                        .analysis_bytes()
                ),
                allowance: 1,
            }
        )
    );
}
