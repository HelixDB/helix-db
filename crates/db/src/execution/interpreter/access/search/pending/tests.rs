use helix_ast::error_code::QueryErrorCode;
use helix_ast::{batch, traversal, value::PropertyInput};
use helix_planner::context::ParamBindings;
use slatedb::object_store::memory::InMemory;

use super::*;
use crate::config::{
    DbConfig, IndexOperationQueueTuning, QueueLayout, TextIndexDefinition, VectorIndexDefinition,
};
use crate::encoding::v2::keys::DataScope;
use crate::error::{IndexBackpressureResource, IndexOperationBatchResource};
use crate::index_lifecycle::queue::publication::PublicationOutcome;
use crate::index_lifecycle::{
    IndexElementKind, IndexEntityId, IndexGenerationId, IndexId, ValidatedDynamicIndexDefinition,
};
use crate::search::vector::VectorDistanceMetric;
use crate::HelixDB;

/// Opens a queued database, publication paused, with `Doc` vector and
/// text indexes.
async fn open(name: &str, layout: QueueLayout) -> HelixDB {
    let db = HelixDB::open_with_object_store_and_config(
        name,
        Arc::new(InMemory::new()),
        DbConfig::new().with_index_operation_queue_tuning(
            IndexOperationQueueTuning::default()
                .with_layout(layout)
                .with_publication_paused_for_tests(),
        ),
    )
    .await
    .unwrap();
    for definition in [
        ValidatedDynamicIndexDefinition::try_from(
            VectorIndexDefinition::new_node("Doc", "embedding", 2, VectorDistanceMetric::Euclidean)
                .unwrap(),
        )
        .unwrap(),
        ValidatedDynamicIndexDefinition::try_from(
            TextIndexDefinition::new_node("Doc", "body").unwrap(),
        )
        .unwrap(),
    ] {
        db.install_index_for_tests(definition).await.unwrap();
    }
    db
}

/// Executes one write batch in a request transaction left uncommitted.
async fn staged(db: &HelixDB, batch: batch::WriteBatch) -> ExecutionContext<'_> {
    let plan = helix_planner::planning::plan_write_batch(
        &batch,
        &db.planner_context(ParamBindings::default()),
    )
    .unwrap();
    let mut context = ExecutionContext::new(db, ParamBindings::default());
    context.enable_request_write_scope().await.unwrap();
    context
        .execute_steps(
            plan.steps(),
            plan.execution_order(),
            plan.root(),
            plan.execution_program(),
        )
        .await
        .unwrap();
    context
}

fn insert(properties: Vec<(&'static str, PropertyInput)>) -> batch::WriteBatch {
    batch::write_batch().var_as("created", traversal::g().add_n("Doc", properties))
}

fn target() -> QueueTarget {
    QueueTarget::new(
        DataScope::LegacyUnscoped,
        IndexId::new(7).unwrap(),
        IndexGenerationId::new(9).unwrap(),
    )
}

fn node(id: u64) -> IndexEntity {
    IndexEntity {
        kind: IndexElementKind::Node,
        id: IndexEntityId::new(id),
    }
}

/// The queued operation of fixture entity `id`.
fn operation(id: u64) -> QueuedOperationId {
    QueuedOperationId::try_from_u128(u128::from(id) + 1).unwrap()
}

/// Committed node `id`, carried by [`operation`] `id`, at `latest`.
fn committed(id: u64, latest: Option<(TextPartition, PendingValue)>) -> CommittedEntity {
    CommittedEntity {
        operation: operation(id),
        pending: PendingEntity {
            entity: node(id),
            latest,
        },
    }
}

/// `count` committed deletions of nodes, oldest first by ID.
fn deleted(count: u64) -> CommittedPending {
    CommittedPending::new(
        (0..count).map(|id| committed(id, None)).collect(),
        CacheInstant::ORIGIN,
    )
}

/// A selection of `count` deleted nodes, oldest first by ID.
fn deletions(consistency: SearchConsistency, count: u64) -> PendingSelection {
    PendingSelection::new(target(), consistency, deleted(count))
}

fn selected(selection: &PendingSelection) -> Vec<u64> {
    selection
        .entities()
        .iter()
        .map(|pending| pending.entity.id.get())
        .collect()
}

#[test]
fn strong_selections_reject_searches_past_the_suppression_limit() {
    let limit = super::super::limits::MAX_SUPPRESSED_SEARCH_RESULTS;
    let mut strong = deletions(SearchConsistency::Strong, limit as u64 + 1);
    let error = strong
        .yield_to_suppression_limit(limit + 1, limit)
        .expect_err("strong search never answers without a committed change");
    assert!(
        matches!(
            error,
            HelixDbError::IndexBackpressure {
                scope: DataScope::LegacyUnscoped,
                index_id: 7,
                resource: IndexBackpressureResource::SuppressedSearchResults,
                requested,
                limit: reported,
            } if requested == limit as u64 + 1 && reported == limit as u64
        ),
        "{error}"
    );
    assert!(error.is_index_backpressure());
    assert_eq!(selected(&strong).len(), limit + 1, "the selection is kept");
}

#[test]
fn eventual_selections_keep_their_oldest_entities_within_the_suppression_limit() {
    let limit = super::super::limits::MAX_SUPPRESSED_SEARCH_RESULTS;
    let mut eventual = deletions(SearchConsistency::Eventual, limit as u64 + 5);
    eventual
        .yield_to_suppression_limit(limit + 1, limit)
        .unwrap();
    let oldest = (0..limit as u64).collect::<Vec<_>>();
    assert_eq!(selected(&eventual), oldest);
    assert_eq!(
        *eventual.superseded,
        oldest.into_iter().collect::<RoaringTreemap>()
    );
    // A selection within the limit can never be past it.
    let error = eventual
        .yield_to_suppression_limit(limit + 1, limit)
        .expect_err("a selection within the limit cannot exceed it");
    assert!(
        matches!(error, HelixDbError::InvariantViolation(_)),
        "{error}"
    );
}

#[test]
fn overlaid_selections_supersede_and_mark_every_local_change() {
    let removed = PendingEntityState::Vector {
        first: None,
        current: None,
    };
    let committed = CommittedPending::new(
        (0..3)
            .map(|id| {
                committed(
                    id,
                    Some((
                        TextPartition::Unpartitioned,
                        PendingValue::Vector(Arc::from([id as f32, 0.0])),
                    )),
                )
            })
            .collect(),
        CacheInstant::ORIGIN,
    );
    // Local changes to a committed pending entity and to one without
    // committed work.
    let selection = PendingSelection::overlaid(
        target(),
        committed.clone(),
        [(node(2), &removed), (node(5), &removed)].into_iter(),
    );
    assert_eq!(selected(&selection), [0, 1, 2, 5]);
    assert!(
        selection
            .entities()
            .iter()
            .filter(|pending| [2, 5].contains(&pending.entity.id.get()))
            .all(|pending| pending.latest.is_none()),
        "the transaction's own latest state replaces the committed one"
    );
    assert_eq!(
        *selection.superseded,
        [0, 1, 2, 5].into_iter().collect::<RoaringTreemap>()
    );
    assert_eq!(
        selection.local(),
        Some(&[2, 5].into_iter().collect::<RoaringTreemap>()),
        "both local changes are exempt from the suppression limit"
    );
    // The shared committed set is untouched for the request's other
    // searches.
    assert_eq!(
        *committed.superseded,
        [0, 1, 2].into_iter().collect::<RoaringTreemap>()
    );
    assert!(committed
        .entities
        .iter()
        .all(|committed| committed.pending.latest.is_some()));
    assert_eq!(
        selection
            .entities()
            .sourced()
            .map(|(source, _)| source)
            .collect::<Vec<_>>(),
        [
            PendingSource::Committed(operation(0)),
            PendingSource::Committed(operation(1)),
            PendingSource::Local,
            PendingSource::Local,
        ],
        "a local change is never served from its committed operation"
    );
    assert_eq!(selection.entities().len(), 4);

    let selection = PendingSelection::overlaid(
        target(),
        deleted(3),
        std::iter::empty::<(IndexEntity, &PendingEntityState)>(),
    );
    assert_eq!(selection.local(), Some(&RoaringTreemap::new()));
    assert_eq!(deletions(SearchConsistency::Eventual, 1).local(), None);
}

#[test]
#[should_panic(expected = "a transaction changes each entity of a generation once")]
fn an_overlay_rejects_a_local_entity_changed_twice() {
    let removed = PendingEntityState::Vector {
        first: None,
        current: None,
    };
    PendingSelection::overlaid(
        target(),
        deleted(1),
        [(node(4), &removed), (node(4), &removed)].into_iter(),
    );
}

/// A selection whose entity `id` has latest state `documents[id]`: text in
/// a partition, or a deletion.
fn texts(
    consistency: SearchConsistency,
    documents: &[Option<(TextPartition, &str)>],
) -> PendingSelection {
    PendingSelection::new(target(), consistency, committed_texts(documents))
}

fn committed_texts(documents: &[Option<(TextPartition, &str)>]) -> CommittedPending {
    CommittedPending::new(
        documents
            .iter()
            .enumerate()
            .map(|(id, document)| {
                committed(
                    id as u64,
                    document
                        .clone()
                        .map(|(partition, text)| (partition, PendingValue::Text(Arc::from(text)))),
                )
            })
            .collect(),
        CacheInstant::ORIGIN,
    )
}

const ANALYZER: crate::config::TextAnalyzerKind = crate::config::TextAnalyzerKind::Standard;

/// What one publication's analysis charges for `texts`.
fn charge(texts: &[&str]) -> u64 {
    texts
        .iter()
        .map(|text| {
            crate::search::text::analyze_text_within_budget(
                ANALYZER,
                text,
                &mut crate::search::text::TextAnalysisMemoryBudget::new(NonZeroU64::MAX),
            )
            .unwrap()
            .1
            .analysis_bytes
        })
        .sum()
}

fn bound(bytes: u64) -> NonZeroU64 {
    NonZeroU64::new(bytes).unwrap()
}

/// `committed` with one write transaction's own `text` overlaid as entity
/// `id` in `partition`.
fn with_local(
    committed: CommittedPending,
    id: u64,
    partition: &TextPartition,
    text: &str,
) -> PendingSelection {
    let local = PendingEntityState::Text {
        first: None,
        current: Some(
            crate::index_lifecycle::queue::producer::QueuedTextDocument {
                partition: partition.clone(),
                text: Arc::from(text),
            },
        ),
    };
    PendingSelection::overlaid(target(), committed, std::iter::once((node(id), &local)))
}

/// A cache no fixture selection fills.
fn unbounded_cache() -> Arc<PendingTextAnalyses> {
    Arc::new(PendingTextAnalyses::new(NonZeroU64::MAX))
}

/// Analyzes `selection`'s text in `partition` within `limit` with
/// `cache`, for a request without a deadline.
async fn analyze(
    selection: &mut PendingSelection,
    partition: &TextPartition,
    limit: NonZeroU64,
    cache: &Arc<PendingTextAnalyses>,
) -> Result<Vec<Option<Arc<IndexedTextAnalysis>>>> {
    selection
        .analyze_text(
            &crate::execution_control::ExecutionControl::unlimited(),
            partition,
            ANALYZER,
            limit,
            cache,
        )
        .await
}

#[tokio::test]
async fn text_analysis_charges_only_text_in_the_searched_partition() {
    let searched = TextPartition::Unpartitioned;
    let other = TextPartition::try_tenant_value(bytes::Bytes::from_static(b"t")).unwrap();
    let documents = [
        Some((searched.clone(), "abcd")),
        None,
        Some((other, "a much longer document elsewhere")),
        Some((searched.clone(), "efgh")),
    ];
    // Exactly at the bound: nothing changes and strong stays exact.
    let limit = bound(charge(&["abcd", "efgh"]));
    for consistency in [SearchConsistency::Strong, SearchConsistency::Eventual] {
        let mut selection = texts(consistency, &documents);
        analyze(&mut selection, &searched, limit, &unbounded_cache())
            .await
            .unwrap();
        assert_eq!(selected(&selection), [0, 1, 2, 3], "{consistency:?}");
        assert_eq!(
            *selection.superseded,
            [0, 1, 2, 3].into_iter().collect::<RoaringTreemap>()
        );
    }
}

/// The charge is per retained token, not per byte: short dense tokens
/// cost far more than their length, so a bound in text bytes would let
/// them through.
#[tokio::test]
async fn dense_short_tokens_are_charged_per_token() {
    let searched = TextPartition::Unpartitioned;
    let dense = "a a a a a a a a";
    let wide = "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz";
    assert!(dense.len() < wide.len() && charge(&[dense]) > 4 * charge(&[wide]));
    let limit = bound(charge(&[wide, wide]));
    let mut strong = texts(
        SearchConsistency::Strong,
        &[
            Some((searched.clone(), wide)),
            Some((searched.clone(), wide)),
        ],
    );
    analyze(&mut strong, &searched, limit, &unbounded_cache())
        .await
        .unwrap();
    let mut strong = texts(
        SearchConsistency::Strong,
        &[Some((searched.clone(), dense))],
    );
    let error = analyze(&mut strong, &searched, limit, &unbounded_cache())
        .await
        .expect_err("dense text shorter than the bound exceeds it");
    assert!(
        matches!(
            error,
            HelixDbError::IndexBackpressure {
                resource: IndexBackpressureResource::PendingTextAnalysisBytes,
                ..
            }
        ),
        "{error}"
    );
}

#[tokio::test]
async fn strong_text_analysis_past_the_bound_fails_with_backpressure() {
    let searched = TextPartition::Unpartitioned;
    let mut strong = texts(
        SearchConsistency::Strong,
        &[
            Some((searched.clone(), "abcd")),
            Some((searched.clone(), "efgh")),
            None,
            Some((searched.clone(), "ij")),
        ],
    );
    // "ij" crosses the bound at its only token, so the charge reached is
    // the whole selection's.
    let limit = charge(&["abcd", "efgh"]) + 2;
    let error = analyze(&mut strong, &searched, bound(limit), &unbounded_cache())
        .await
        .expect_err("strong search never analyzes past the bound");
    let requested = charge(&["abcd", "efgh", "ij"]);
    assert!(
        matches!(
            error,
            HelixDbError::IndexBackpressure {
                scope: DataScope::LegacyUnscoped,
                index_id: 7,
                resource: IndexBackpressureResource::PendingTextAnalysisBytes,
                requested: reached,
                limit: reported,
            } if reached == requested && reported == limit
        ),
        "{error}"
    );
    assert!(error.is_index_backpressure());
    assert_eq!(selected(&strong), [0, 1, 2, 3], "the selection is kept");
}

#[tokio::test]
async fn eventual_text_analysis_keeps_the_longest_prefix_within_the_bound() {
    let searched = TextPartition::Unpartitioned;
    let documents = [
        Some((searched.clone(), "abcd")),
        None,
        Some((searched.clone(), "efgh")),
        None,
        Some((searched.clone(), "ij")),
    ];
    let mut eventual = texts(SearchConsistency::Eventual, &documents);
    let analyses = analyze(
        &mut eventual,
        &searched,
        bound(charge(&["abcd", "efgh"]) - 1),
        &unbounded_cache(),
    )
    .await
    .unwrap();
    // The deletion after the first document costs nothing, but the
    // prefix ends at the first document past the bound.
    assert_eq!(selected(&eventual), [0, 1]);
    assert_eq!(analyzed_entities(&analyses), [true, false]);
    assert_eq!(
        *eventual.superseded,
        [0, 1].into_iter().collect::<RoaringTreemap>()
    );
    // A first document past the bound leaves nothing to overlay.
    let mut eventual = texts(SearchConsistency::Eventual, &documents);
    let analyses = analyze(
        &mut eventual,
        &searched,
        bound(charge(&["abcd"]) - 1),
        &unbounded_cache(),
    )
    .await
    .unwrap();
    assert!(analyses.is_empty());
    assert!(eventual.entities().is_empty());
    assert!(eventual.superseded.is_empty());
}

/// A write transaction's own documents are charged first. No publication
/// clears them, so past the bound alone they fail the write for good;
/// committed documents past the bound beside them fail it retryably.
#[tokio::test]
async fn a_write_transactions_own_text_is_charged_first_and_fails_it_for_good() {
    let searched = TextPartition::Unpartitioned;
    let other = TextPartition::try_tenant_value(bytes::Bytes::from_static(b"t")).unwrap();
    let committed = || {
        committed_texts(&[
            Some((searched.clone(), "abcd")),
            Some((searched.clone(), "efgh")),
        ])
    };
    let own = "one two three";
    let limit = charge(&["abcd", "efgh"]);
    assert!(charge(&[own]) > limit);
    // Its own document past the bound alone, even overlaying a committed
    // entity, can never be searched.
    for id in [1, 2] {
        let mut selection = with_local(committed(), id, &searched, own);
        let error = analyze(&mut selection, &searched, bound(limit), &unbounded_cache())
            .await
            .expect_err("a write's own text past the bound fails it");
        assert!(
            matches!(
                error,
                HelixDbError::IndexOperationBatchTooLarge {
                    index_id: 7,
                    resource: IndexOperationBatchResource::PendingTextAnalysisBytes,
                    observed,
                    limit: reported,
                } if observed == charge(&[own]) && reported == limit
            ),
            "{error}"
        );
        assert!(!error.is_index_backpressure());
    }
    // Within the bound, committed documents past it beside it fail the
    // search retryably, charging its own document first.
    let mut selection = with_local(committed(), 2, &searched, "ij");
    let error = analyze(&mut selection, &searched, bound(limit), &unbounded_cache())
        .await
        .expect_err("committed text past the bound beside the write's own fails it");
    assert!(
        matches!(
            error,
            HelixDbError::IndexBackpressure {
                resource: IndexBackpressureResource::PendingTextAnalysisBytes,
                requested,
                ..
            } if requested == charge(&["ij", "abcd", "efgh"])
        ),
        "{error}"
    );
    // Its own text in another partition costs nothing.
    let mut selection = with_local(committed(), 2, &other, own);
    analyze(&mut selection, &searched, bound(limit), &unbounded_cache())
        .await
        .unwrap();
    assert_eq!(selected(&selection), [0, 1, 2]);
}

/// Analyses `selection` returned, as whether each entity has one.
fn analyzed_entities(analyses: &[Option<Arc<IndexedTextAnalysis>>]) -> Vec<bool> {
    analyses.iter().map(Option::is_some).collect()
}

/// A strong selection analyzes each document once: it caches the
/// analyses of its committed operations, and a later selection of the
/// same operations reuses them and is charged exactly the same, while a
/// selection without one (published) drops it from the cache.
#[tokio::test]
async fn strong_selections_cache_and_reuse_committed_analyses() {
    let searched = TextPartition::Unpartitioned;
    let other = TextPartition::try_tenant_value(bytes::Bytes::from_static(b"t")).unwrap();
    let documents = [
        Some((searched.clone(), "abcd")),
        None,
        Some((other.clone(), "elsewhere")),
        Some((searched.clone(), "efgh ij")),
    ];
    let cache = unbounded_cache();
    let limit = bound(charge(&["abcd", "efgh ij"]));
    let first = analyze(
        &mut texts(SearchConsistency::Strong, &documents),
        &searched,
        limit,
        &cache,
    )
    .await
    .unwrap();
    assert_eq!(analyzed_entities(&first), [true, false, false, true]);
    assert_eq!(first[0].as_ref().unwrap().text(), "abcd");
    assert_eq!(cache.cached(target(), &searched), 2);
    assert_eq!(
        cache.cached(target(), &other),
        0,
        "only the searched partition"
    );
    assert_eq!(cache.held_bytes(), limit.get());

    let second = analyze(
        &mut texts(SearchConsistency::Strong, &documents),
        &searched,
        limit,
        &cache,
    )
    .await
    .unwrap();
    for (reused, analyzed) in second.iter().zip(&first) {
        assert_eq!(reused.is_some(), analyzed.is_some());
        if let (Some(reused), Some(analyzed)) = (reused, analyzed) {
            assert!(Arc::ptr_eq(reused, analyzed), "the analysis is reused");
        }
    }
    // Reused analyses are charged what analyzing them charged: one byte
    // less fails exactly where analysis would.
    let error = analyze(
        &mut texts(SearchConsistency::Strong, &documents),
        &searched,
        bound(limit.get() - 1),
        &cache,
    )
    .await
    .expect_err("reused analyses still count toward the bound");
    assert!(
        matches!(
            error,
            HelixDbError::IndexBackpressure {
                resource: IndexBackpressureResource::PendingTextAnalysisBytes,
                requested,
                ..
            } if requested == limit.get()
        ),
        "{error}"
    );

    // Publication acknowledged the first operation: a selection without
    // it replaces the partition's entries.
    let published = CommittedPending::new(
        committed_texts(&documents)
            .entities
            .iter()
            .skip(1)
            .cloned()
            .collect(),
        CacheInstant::ORIGIN,
    );
    analyze(
        &mut PendingSelection::new(target(), SearchConsistency::Strong, published),
        &searched,
        limit,
        &cache,
    )
    .await
    .unwrap();
    assert_eq!(cache.cached(target(), &searched), 1);
    assert_eq!(cache.held_bytes(), charge(&["efgh ij"]));
}

/// A strong search past the bound caches the analyses it made before
/// stopping, so a retry before publication reuses them; eventual
/// searches only read the cache.
#[tokio::test]
async fn refused_strong_and_eventual_selections_keep_the_cache_useful() {
    let searched = TextPartition::Unpartitioned;
    let documents = [
        Some((searched.clone(), "abcd")),
        Some((searched.clone(), "efgh")),
        Some((searched.clone(), "ij")),
    ];
    let cache = unbounded_cache();
    let limit = bound(charge(&["abcd", "efgh"]));
    let eventual = analyze(
        &mut texts(SearchConsistency::Eventual, &documents),
        &searched,
        limit,
        &cache,
    )
    .await
    .unwrap();
    assert_eq!(analyzed_entities(&eventual), [true, true]);
    assert_eq!(
        cache.held_bytes(),
        0,
        "eventual selections never fill the cache"
    );

    for attempt in 0..2 {
        let error = analyze(
            &mut texts(SearchConsistency::Strong, &documents),
            &searched,
            limit,
            &cache,
        )
        .await
        .expect_err("the backlog exceeds the bound");
        assert!(
            matches!(
                error,
                HelixDbError::IndexBackpressure {
                    resource: IndexBackpressureResource::PendingTextAnalysisBytes,
                    requested,
                    ..
                } if requested == charge(&["abcd", "efgh"]) + 2
            ),
            "attempt {attempt}: {error}"
        );
        assert_eq!(cache.cached(target(), &searched), 2, "attempt {attempt}");
    }
    // An eventual selection reuses them and keeps its prefix.
    let mut eventual = texts(SearchConsistency::Eventual, &documents);
    let reused = analyze(&mut eventual, &searched, limit, &cache)
        .await
        .unwrap();
    assert_eq!(selected(&eventual), [0, 1]);
    let cached = cache.get(target(), &searched).unwrap();
    for (id, analysis) in reused.iter().enumerate() {
        assert!(Arc::ptr_eq(
            analysis.as_ref().unwrap(),
            &cached[&operation(id as u64)]
        ));
    }
    // A cached document past the bound is refused where analyzing it
    // would be: reserving its text, or at the token where analysis
    // stops, whether every document is cached or none is.
    let warm = || async {
        let cache = unbounded_cache();
        analyze(
            &mut texts(SearchConsistency::Strong, &documents),
            &searched,
            bound(u64::MAX),
            &cache,
        )
        .await
        .unwrap();
        assert_eq!(cache.cached(target(), &searched), 3);
        cache
    };
    for (limit, requested) in [
        (
            charge(&["abcd"]) + 1,
            charge(&["abcd"]) + "efgh".len() as u64,
        ),
        (charge(&["abcd", "efgh"]) - 1, charge(&["abcd", "efgh"])),
    ] {
        for cache in [warm().await, unbounded_cache()] {
            let error = analyze(
                &mut texts(SearchConsistency::Strong, &documents),
                &searched,
                bound(limit),
                &cache,
            )
            .await
            .expect_err("the second document does not fit");
            assert!(
                matches!(
                    error,
                    HelixDbError::IndexBackpressure { requested: reached, .. }
                        if reached == requested
                ),
                "{limit}: {error}"
            );
        }
    }
}

/// A write transaction's own documents are analyzed for each search and
/// never cached, including one that overlays a committed entity.
#[tokio::test]
async fn a_write_transactions_own_text_is_never_cached() {
    let searched = TextPartition::Unpartitioned;
    let cache = unbounded_cache();
    let mut selection = with_local(
        committed_texts(&[
            Some((searched.clone(), "abcd")),
            Some((searched.clone(), "efgh")),
        ]),
        1,
        &searched,
        "own",
    );
    assert_eq!(
        selection
            .entities()
            .sourced()
            .map(|(source, pending)| (source, pending.entity.id.get()))
            .collect::<Vec<_>>(),
        [
            (PendingSource::Committed(operation(0)), 0),
            (PendingSource::Local, 1)
        ]
    );
    let analyses = analyze(&mut selection, &searched, bound(u64::MAX), &cache)
        .await
        .unwrap();
    assert_eq!(analyzed_entities(&analyses), [true, true]);
    assert_eq!(analyses[1].as_ref().unwrap().text(), "own");
    assert_eq!(cache.cached(target(), &searched), 1);
    assert_eq!(cache.held_bytes(), charge(&["abcd"]));
}

/// An operation ID names one immutable payload, so a cached analysis of
/// other text is an invariant violation rather than a stale hit.
#[tokio::test]
async fn a_cached_analysis_of_other_text_fails_closed() {
    let searched = TextPartition::Unpartitioned;
    let cache = unbounded_cache();
    cache.replace(
        target(),
        &searched,
        HashMap::from([(operation(0), fresh_analysis("other"))]),
        cache.now(),
    );
    let error = analyze(
        &mut texts(
            SearchConsistency::Strong,
            &[Some((searched.clone(), "abcd"))],
        ),
        &searched,
        bound(u64::MAX),
        &cache,
    )
    .await
    .expect_err("a mismatched cached analysis is never used");
    assert!(
        matches!(error, HelixDbError::InvariantViolation(_)),
        "{error}"
    );
}

/// `text` analyzed outside any search.
fn fresh_analysis(text: &str) -> Arc<IndexedTextAnalysis> {
    Arc::new(
        crate::search::text::analyze_text_for_indexing(
            ANALYZER,
            text.to_string(),
            &mut crate::search::text::TextAnalysisMemoryBudget::new(NonZeroU64::MAX),
        )
        .unwrap(),
    )
}

/// Whether `analysis` finishes while the test holds the analysis turn.
/// One that waits for the turn never does; one that does not wait
/// finishes within the generous timeout.
async fn finishes_without_the_turn<T>(analysis: impl std::future::Future<Output = T>) -> bool {
    tokio::time::timeout(std::time::Duration::from_secs(30), analysis)
        .await
        .is_ok()
}

/// Strong selections that would analyze text afresh take turns: one
/// waiting for the turn then reuses what the holder cached instead of
/// analyzing it again, while selections analyzing nothing afresh and
/// eventual ones never wait. A write transaction's own text always does.
#[tokio::test]
async fn strong_selections_take_turns_to_analyze_uncached_text() {
    let searched = TextPartition::Unpartitioned;
    let other = TextPartition::try_tenant_value(bytes::Bytes::from_static(b"t")).unwrap();
    let documents = [
        Some((searched.clone(), "abcd")),
        None,
        Some((searched.clone(), "efgh")),
    ];
    let cache = unbounded_cache();
    let limit = bound(u64::MAX);
    let turn = cache.analyzing().await;
    for (consistency, documents) in [
        (SearchConsistency::Eventual, &documents[..]),
        (
            SearchConsistency::Strong,
            &[None, Some((other.clone(), "abcd"))],
        ),
    ] {
        let mut selection = texts(consistency, documents);
        assert!(
            finishes_without_the_turn(analyze(&mut selection, &searched, limit, &cache)).await,
            "{consistency:?} {documents:?}"
        );
    }
    assert_eq!(cache.held_bytes(), 0);

    let mut cold = texts(SearchConsistency::Strong, &documents);
    let mut cold = Box::pin(analyze(&mut cold, &searched, limit, &cache));
    // It starts, finds nothing cached, and waits for the turn.
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), &mut cold)
            .await
            .is_err()
    );
    // The holder caches the selection while the cold search waits.
    let held = [(0, "abcd"), (2, "efgh")]
        .into_iter()
        .map(|(id, text)| (operation(id), fresh_analysis(text)))
        .collect::<HashMap<_, _>>();
    cache.replace(target(), &searched, held.clone(), cache.now());
    let mut warm = texts(SearchConsistency::Strong, &documents);
    assert!(
        finishes_without_the_turn(analyze(&mut warm, &searched, limit, &cache)).await,
        "a cached selection never waits"
    );
    let mut local = with_local(committed_texts(&documents), 1, &searched, "own");
    let mut local = Box::pin(analyze(&mut local, &searched, limit, &cache));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), &mut local)
            .await
            .is_err(),
        "its own text is never cached"
    );

    drop(turn);
    let reused = cold.await.unwrap();
    assert_eq!(analyzed_entities(&reused), [true, false, true]);
    for (id, analysis) in [(0, &reused[0]), (2, &reused[2])] {
        assert!(Arc::ptr_eq(
            analysis.as_ref().unwrap(),
            &held[&operation(id)]
        ));
    }
    let own = local.await.unwrap();
    assert_eq!(own[2].as_ref().unwrap().text(), "own");
}

/// An expired request analyzes nothing, and a request dropped while it
/// waits for the turn leaves the turn to the next one.
#[tokio::test]
async fn abandoned_analyses_leave_the_cache_and_the_turn_to_others() {
    let searched = TextPartition::Unpartitioned;
    let cache = unbounded_cache();
    let documents = (0..64)
        .map(|_| Some((searched.clone(), "abcd")))
        .collect::<Vec<_>>();
    let error = texts(SearchConsistency::Strong, &documents)
        .analyze_text(
            &crate::execution_control::ExecutionControl::from_timeout(std::time::Duration::ZERO),
            &searched,
            ANALYZER,
            bound(u64::MAX),
            &cache,
        )
        .await
        .expect_err("an expired request analyzes nothing");
    assert!(matches!(error, HelixDbError::QueryDeadlineExceeded));
    assert_eq!(cache.held_bytes(), 0);

    // A request dropped while waiting for the turn leaves it to the
    // next one.
    let turn = cache.analyzing().await;
    let mut abandoned = texts(SearchConsistency::Strong, &documents);
    let mut abandoned = Box::pin(analyze(&mut abandoned, &searched, bound(u64::MAX), &cache));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), &mut abandoned)
            .await
            .is_err()
    );
    drop(abandoned);
    drop(turn);
    let analyses = analyze(
        &mut texts(SearchConsistency::Strong, &documents),
        &searched,
        bound(u64::MAX),
        &cache,
    )
    .await
    .unwrap();
    assert_eq!(analyses.len(), documents.len());
    assert_eq!(cache.cached(target(), &searched), documents.len());
}

/// A strong search whose request stops awaiting it mid-analysis, by being
/// dropped, retired, or expiring, keeps the turn until its blocking work
/// stops before its next document. It then caches what it analyzed and
/// what the cache held for the rest of its selection, so the strong
/// search waiting for the turn never analyzes beside it and resumes where
/// it stopped: every document is analyzed once.
#[tokio::test]
async fn an_abandoned_turn_holder_keeps_the_turn_until_its_analysis_stops() {
    use crate::execution_control::{ExecutionControl, ReaderRetirementCancellation};
    use std::collections::HashSet;
    use std::time::Duration;

    #[derive(Debug, Clone, Copy)]
    enum Abandonment {
        Dropped,
        Retired,
        Expired,
    }
    let searched = TextPartition::Unpartitioned;
    let documents = ["abcd", "efgh", "ijkl", "mnop"].map(|text| Some((searched.clone(), text)));
    let limit = bound(u64::MAX);
    for abandonment in [
        Abandonment::Dropped,
        Abandonment::Retired,
        Abandonment::Expired,
    ] {
        let cache = unbounded_cache();
        let tail = fresh_analysis("mnop");
        cache.replace(
            target(),
            &searched,
            HashMap::from([(operation(3), Arc::clone(&tail))]),
            cache.now(),
        );
        let retirement = ReaderRetirementCancellation::new();
        let control = match abandonment {
            Abandonment::Dropped => ExecutionControl::unlimited(),
            Abandonment::Retired => ExecutionControl::unlimited()
                .with_reader_retirement_cancellation(retirement.clone()),
            Abandonment::Expired => ExecutionControl::from_timeout(Duration::from_secs(2)),
        };

        // The first search takes the turn, analyzes its first document,
        // and pauses.
        let pause = cache.pause_analysis().await;
        let mut first = texts(SearchConsistency::Strong, &documents);
        let mut first =
            Box::pin(control.run(first.analyze_text(&control, &searched, ANALYZER, limit, &cache)));
        while cache.analyzed() == 0 {
            assert!(
                tokio::time::timeout(Duration::from_millis(10), &mut first)
                    .await
                    .is_err(),
                "{abandonment:?}: the first search pauses"
            );
        }
        // A second strong search finds its first document uncached and
        // waits for the turn.
        let mut second = texts(SearchConsistency::Strong, &documents);
        let mut second = Box::pin(analyze(&mut second, &searched, limit, &cache));
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut second)
                .await
                .is_err(),
            "{abandonment:?}: the second search waits for the turn"
        );

        // The first request stops awaiting its analysis, which keeps the
        // turn and has cached nothing yet.
        match abandonment {
            Abandonment::Dropped => drop(first),
            Abandonment::Retired => {
                retirement.cancel();
                let error = first.await.expect_err("a retired request fails");
                assert!(
                    matches!(error, HelixDbError::QueryCancelledByReaderRetirement),
                    "{error}"
                );
            }
            Abandonment::Expired => {
                let error = first.await.expect_err("an expired request fails");
                assert!(
                    matches!(error, HelixDbError::QueryDeadlineExceeded),
                    "{error}"
                );
            }
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut second)
                .await
                .is_err(),
            "{abandonment:?}: the abandoned analysis keeps the turn"
        );
        assert_eq!(cache.cached(target(), &searched), 1, "{abandonment:?}");

        // Resumed, it stops before its next document and caches what it
        // analyzed beside the tail the cache held. The second search then
        // takes the turn, reuses that, and pauses after its own first
        // fresh analysis, before caching anything.
        drop(pause);
        let pause = cache.pause_analysis().await;
        while cache.analyzed() < 2 {
            assert!(
                tokio::time::timeout(Duration::from_millis(10), &mut second)
                    .await
                    .is_err(),
                "{abandonment:?}: the second search pauses"
            );
        }
        let held = cache.get(target(), &searched).unwrap();
        assert_eq!(
            held.keys().copied().collect::<HashSet<_>>(),
            HashSet::from([operation(0), operation(3)]),
            "{abandonment:?}: the stopped search keeps its prefix and the cached tail"
        );

        drop(pause);
        let analyses = second.await.unwrap();
        assert_eq!(analyzed_entities(&analyses), [true; 4]);
        assert!(Arc::ptr_eq(
            analyses[0].as_ref().unwrap(),
            &held[&operation(0)]
        ));
        assert!(Arc::ptr_eq(analyses[3].as_ref().unwrap(), &tail));
        assert_eq!(
            cache.analyzed(),
            3,
            "{abandonment:?}: no document is analyzed twice"
        );
        assert_eq!(cache.cached(target(), &searched), documents.len());
    }
}

/// A strong search whose queue was read before publication drained it
/// and released its analyses answers exactly but caches nothing when it
/// finishes afterwards: no later search selects those operations. One
/// whose queue was read since caches as usual.
#[tokio::test]
async fn a_search_read_before_its_queue_drained_caches_nothing() {
    use std::time::Duration;

    let searched = TextPartition::Unpartitioned;
    let documents = ["abcd", "efgh"].map(|text| Some((searched.clone(), text)));
    let limit = bound(u64::MAX);
    let cache = unbounded_cache();
    let read_now = || {
        PendingSelection::new(
            target(),
            SearchConsistency::Strong,
            CommittedPending {
                read: cache.now(),
                ..committed_texts(&documents)
            },
        )
    };

    // It pauses after its first fresh analysis while the queue drains.
    let pause = cache.pause_analysis().await;
    let mut stale = read_now();
    let mut stale = Box::pin(analyze(&mut stale, &searched, limit, &cache));
    while cache.analyzed() == 0 {
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut stale)
                .await
                .is_err(),
            "the search pauses"
        );
    }
    cache.forget(target());
    drop(pause);
    let analyses = stale.await.unwrap();
    assert_eq!(analyzed_entities(&analyses), [true, true]);
    assert_eq!(cache.cached(target(), &searched), 0);
    assert_eq!(cache.held_bytes(), 0);

    analyze(&mut read_now(), &searched, limit, &cache)
        .await
        .unwrap();
    assert_eq!(cache.cached(target(), &searched), documents.len());
}

/// A strong search whose request stops awaiting it, by being dropped or
/// expiring, while it walks reused analyses stops at its next check
/// rather than walking the rest of its selection with the turn. It still
/// caches what it analyzed beside what the cache held.
#[tokio::test]
async fn an_abandoned_walk_over_reused_analyses_stops_at_its_next_check() {
    use crate::execution_control::ExecutionControl;
    use std::time::Duration;

    let searched = TextPartition::Unpartitioned;
    let count = 3 * ANALYSIS_CHECK_STEP;
    let documents = (0..count)
        .map(|_| Some((searched.clone(), "abcd")))
        .collect::<Vec<_>>();
    let limit = bound(u64::MAX);
    for expires in [false, true] {
        let cache = unbounded_cache();
        let reused = fresh_analysis("abcd");
        // Every document but the first is cached.
        cache.replace(
            target(),
            &searched,
            (1..count as u64)
                .map(|id| (operation(id), Arc::clone(&reused)))
                .collect(),
            cache.now(),
        );
        let control = if expires {
            ExecutionControl::from_timeout(Duration::from_secs(2))
        } else {
            ExecutionControl::unlimited()
        };

        // It takes the turn, analyzes its first document, and pauses.
        let pause = cache.pause_analysis().await;
        let mut selection = texts(SearchConsistency::Strong, &documents);
        let mut search = Box::pin(
            control.run(selection.analyze_text(&control, &searched, ANALYZER, limit, &cache)),
        );
        while cache.analyzed() == 0 {
            assert!(
                tokio::time::timeout(Duration::from_millis(10), &mut search)
                    .await
                    .is_err(),
                "expires {expires}: the search pauses"
            );
        }
        assert_eq!(cache.reused(), 0, "expires {expires}");
        if expires {
            let error = search.await.expect_err("an expired request fails");
            assert!(
                matches!(error, HelixDbError::QueryDeadlineExceeded),
                "{error}"
            );
        } else {
            drop(search);
        }

        // Resumed, it reuses analyses only up to its next check, then
        // caches and passes the turn on.
        drop(pause);
        drop(cache.analyzing().await);
        assert_eq!(
            cache.reused(),
            ANALYSIS_CHECK_STEP - 1,
            "expires {expires}: it stops at its next check"
        );
        assert_eq!(cache.analyzed(), 1);
        assert_eq!(
            cache.cached(target(), &searched),
            count,
            "expires {expires}: what it analyzed and what the cache held"
        );
    }
}

/// The property `family` indexes, set for a document at `position`.
fn indexed(family: QueueFamily, position: f32) -> (&'static str, PropertyInput) {
    match family {
        QueueFamily::Vector => ("embedding", PropertyInput::from(vec![position, 0.0])),
        QueueFamily::Text => ("body", PropertyInput::from(format!("shared {position}"))),
        QueueFamily::Substring => unreachable!("vector and text searches only"),
    }
}

/// "Insert a document, then rank documents through the `family` index."
fn insert_and_search(family: QueueFamily, position: f32) -> batch::WriteBatch {
    let ranked = match family {
        QueueFamily::Vector => {
            traversal::g().vector_search_nodes("Doc", "embedding", vec![position, 0.0], 2, None)
        }
        QueueFamily::Text => traversal::g().text_search_nodes("Doc", "body", "shared", 2, None),
        QueueFamily::Substring => unreachable!("vector and text searches only"),
    };
    insert(vec![indexed(family, position)]).var_as("nearest", ranked)
}

#[tokio::test]
async fn write_searches_conflict_with_concurrent_commits_to_the_searched_generation() {
    for layout in [QueueLayout::Map, QueueLayout::Rows] {
        for (family, other) in [
            (QueueFamily::Vector, QueueFamily::Text),
            (QueueFamily::Text, QueueFamily::Vector),
        ] {
            let label = format!("{layout:?}-{family:?}");
            let db = open(&format!("pending-write-skew-{label}"), layout).await;

            // Each transaction sees only its own insert. In either serial
            // order the later one would see both, so both may not commit.
            let mut first = staged(&db, insert_and_search(family, 0.0)).await;
            let mut second = staged(&db, insert_and_search(family, 0.1)).await;
            first.commit_request_write_scope().await.unwrap();
            let error = second
                .commit_request_write_scope()
                .await
                .expect_err("a search that missed a concurrent enqueue must not commit");
            assert_eq!(
                error.error_code(),
                QueryErrorCode::TransactionConflict,
                "{label}"
            );

            // Writes that search nothing gain no queue dependency.
            let mut first = staged(&db, insert(vec![indexed(family, 1.0)])).await;
            let mut second = staged(&db, insert(vec![indexed(family, 2.0)])).await;
            first.commit_request_write_scope().await.unwrap();
            second.commit_request_write_scope().await.unwrap();

            // The dependency covers only the searched generation's queue.
            let mut searching = staged(&db, insert_and_search(family, 3.0)).await;
            let mut unsearched = staged(&db, insert(vec![indexed(other, 3.0)])).await;
            unsearched.commit_request_write_scope().await.unwrap();
            searching.commit_request_write_scope().await.unwrap();

            // The index worker acknowledging the searched generation's work
            // also changes what the search read.
            let mut searching = staged(&db, insert_and_search(family, 4.0)).await;
            let published = db
                .index_queue_publisher()
                .unwrap()
                .publish_once(crate::index_lifecycle::queue::tests::target(&db, family).await)
                .await
                .unwrap();
            assert!(
                matches!(published, PublicationOutcome::Published { .. }),
                "{label}: {published:?}"
            );
            let error = searching
                .commit_request_write_scope()
                .await
                .expect_err("a search that missed a concurrent acknowledgement must not commit");
            assert_eq!(
                error.error_code(),
                QueryErrorCode::TransactionConflict,
                "{label}"
            );
            db.close().await.unwrap();
        }
    }
}

fn selected_read(count: u64) -> CommittedRead {
    CommittedRead::Selected(deleted(count))
}

fn selected_count(read: &CommittedRead) -> usize {
    match read {
        CommittedRead::Selected(committed) => committed.entities.len(),
        CommittedRead::PastStrongVectorBound { .. } => panic!("{read:?} selected nothing"),
    }
}

#[tokio::test]
async fn pending_sets_read_each_queue_and_consistency_once() {
    let sets = PendingSets::default();
    let other = QueueTarget::new(
        DataScope::LegacyUnscoped,
        IndexId::new(7).unwrap(),
        IndexGenerationId::new(10).unwrap(),
    );
    // A failed read leaves the set unread, and the next search reads it.
    let error = sets
        .get_or_read(target(), SearchConsistency::Strong, async {
            Err(HelixDbError::IndexCatalogCorruption("damaged".to_string()))
        })
        .await
        .expect_err("a failed read fails its search");
    assert!(matches!(error, HelixDbError::IndexCatalogCorruption(_)));
    let read = sets
        .get_or_read(target(), SearchConsistency::Strong, async {
            Ok(selected_read(2))
        })
        .await
        .unwrap();
    assert_eq!(selected_count(&read), 2);
    // Later searches reuse it without reading.
    let reused = sets
        .get_or_read(target(), SearchConsistency::Strong, async {
            Err(HelixDbError::InvariantViolation("read twice".to_string()))
        })
        .await
        .unwrap();
    assert_eq!(selected_count(&reused), 2);
    assert_eq!(sets.reads(), 2);
    // Another consistency or generation is another set.
    for (target, consistency) in [
        (target(), SearchConsistency::Eventual),
        (other, SearchConsistency::Strong),
    ] {
        let read = sets
            .get_or_read(target, consistency, async { Ok(selected_read(1)) })
            .await
            .unwrap();
        assert_eq!(selected_count(&read), 1);
    }
    assert_eq!(sets.reads(), 4);

    // Concurrent first searches wait for one read.
    let sets = PendingSets::default();
    let (first, second) = tokio::join!(
        sets.get_or_read(target(), SearchConsistency::Strong, async {
            tokio::task::yield_now().await;
            Ok(selected_read(3))
        }),
        sets.get_or_read(target(), SearchConsistency::Strong, async {
            Ok(selected_read(1))
        }),
    );
    assert_eq!(selected_count(&first.unwrap()), 3);
    assert_eq!(selected_count(&second.unwrap()), 3);
    assert_eq!(sets.reads(), 1);

    // A refused strong vector read is reused too.
    let sets = PendingSets::default();
    for _ in 0..2 {
        let read = sets
            .get_or_read(target(), SearchConsistency::Strong, async {
                Ok(CommittedRead::PastStrongVectorBound {
                    reached: 9,
                    limit: 8,
                })
            })
            .await
            .unwrap();
        assert!(matches!(
            read,
            CommittedRead::PastStrongVectorBound {
                reached: 9,
                limit: 8
            }
        ));
    }
    assert_eq!(sets.reads(), 1);
}

/// Commits one document indexed by both families at `position`.
async fn commit_document(db: &HelixDB, position: f32) {
    let mut context = staged(
        db,
        insert(vec![
            indexed(QueueFamily::Vector, position),
            indexed(QueueFamily::Text, position),
        ]),
    )
    .await;
    context.commit_request_write_scope().await.unwrap();
}

fn rank_both(batch: batch::ReadBatch, suffix: &str, position: f32, k: usize) -> batch::ReadBatch {
    batch
        .var_as(
            &format!("vector{suffix}"),
            traversal::g().vector_search_nodes("Doc", "embedding", vec![position, 0.0], k, None),
        )
        .var_as(
            &format!("text{suffix}"),
            traversal::g().text_search_nodes("Doc", "body", "shared", k, None),
        )
}

/// Every search of one request, read or write, shares one read of each
/// queue it searches.
#[tokio::test]
async fn one_request_reads_each_searched_queue_once() {
    for layout in [QueueLayout::Map, QueueLayout::Rows] {
        let db = open(&format!("pending-reuse-{layout:?}"), layout).await;
        for position in [0.0, 1.0, 2.0] {
            commit_document(&db, position).await;
        }
        let batch = (0..3).fold(batch::read_batch(), |batch, index| {
            rank_both(batch, &index.to_string(), index as f32, index + 1)
        });
        for consistency in [SearchConsistency::Strong, SearchConsistency::Eventual] {
            let plan = helix_planner::planning::plan_read_batch(
                &batch,
                &db.planner_context(ParamBindings::default()),
            )
            .unwrap();
            let mut context = ExecutionContext::new(&db, ParamBindings::default());
            context.search_consistency = consistency;
            context.enable_request_read_view().await.unwrap();
            context
                .execute_steps(
                    plan.steps(),
                    plan.execution_order(),
                    plan.root(),
                    plan.execution_program(),
                )
                .await
                .unwrap();
            assert_eq!(
                context.pending_sets.reads(),
                2,
                "{layout:?} {consistency:?}: one read per queue"
            );
            context.close_request_read_view().unwrap();
        }

        // A write batch that changes and searches both indexes in turn.
        let batch = (0..3).fold(batch::write_batch(), |batch, index| {
            let position = 10.0 + index as f32;
            batch
                .var_as(
                    &format!("created{index}"),
                    traversal::g().add_n(
                        "Doc",
                        vec![
                            indexed(QueueFamily::Vector, position),
                            indexed(QueueFamily::Text, position),
                        ],
                    ),
                )
                .var_as(
                    &format!("vector{index}"),
                    traversal::g().vector_search_nodes(
                        "Doc",
                        "embedding",
                        vec![position, 0.0],
                        1,
                        None,
                    ),
                )
                .var_as(
                    &format!("text{index}"),
                    traversal::g().text_search_nodes("Doc", "body", "shared", 1, None),
                )
        });
        let mut context = staged(&db, batch).await;
        assert_eq!(context.pending_sets.reads(), 2, "{layout:?}: writes reuse");

        // Committing, opening, and aborting the transaction forget every
        // set; the next transaction reads its own view.
        let forgotten = |context: &ExecutionContext<'_>, before: &Arc<PendingSets>| {
            !Arc::ptr_eq(before, &context.pending_sets) && context.pending_sets.reads() == 0
        };
        let before = Arc::clone(&context.pending_sets);
        context.commit_request_write_scope().await.unwrap();
        assert!(forgotten(&context, &before), "{layout:?}: commit");
        let before = Arc::clone(&context.pending_sets);
        context.enable_request_write_scope().await.unwrap();
        assert!(forgotten(&context, &before), "{layout:?}: open");
        let before = Arc::clone(&context.pending_sets);
        context.abort_request_write_scope();
        assert!(forgotten(&context, &before), "{layout:?}: abort");
        db.close().await.unwrap();
    }
}
