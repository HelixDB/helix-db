use bytes::Bytes;

use super::*;
use crate::config::TextAnalyzerKind;
use crate::encoding::v2::keys::scope::DataScope;
use crate::index_lifecycle::{IndexGenerationId, IndexId};
use crate::search::text::{analyze_text_for_indexing, TextAnalysisMemoryBudget};

fn target(generation: u64) -> QueueTarget {
    QueueTarget::new(
        DataScope::LegacyUnscoped,
        IndexId::new(3).unwrap(),
        IndexGenerationId::new(generation).unwrap(),
    )
}

fn operation(id: u128) -> QueuedOperationId {
    QueuedOperationId::try_from_u128(id).unwrap()
}

fn analysis(text: &str) -> Arc<IndexedTextAnalysis> {
    Arc::new(
        analyze_text_for_indexing(
            TextAnalyzerKind::Standard,
            text.to_string(),
            &mut TextAnalysisMemoryBudget::new(NonZeroU64::MAX),
        )
        .unwrap(),
    )
}

fn analyses(entries: &[(u128, &Arc<IndexedTextAnalysis>)]) -> PartitionAnalyses {
    entries
        .iter()
        .map(|(id, analysis)| (operation(*id), Arc::clone(analysis)))
        .collect()
}

fn found(
    cache: &PendingTextAnalyses,
    target: QueueTarget,
    partition: &TextPartition,
    ids: &[u128],
) -> Vec<bool> {
    let cached = cache.get(target, partition);
    ids.iter()
        .map(|id| {
            cached
                .as_ref()
                .is_some_and(|cached| cached.contains_key(&operation(*id)))
        })
        .collect()
}

fn tenant(name: &'static str) -> TextPartition {
    TextPartition::TenantValue(Bytes::from_static(name.as_bytes()))
}

#[test]
fn a_replacement_keeps_exactly_the_latest_selection() {
    let (one, two) = (analysis("alpha beta"), analysis("gamma"));
    let charge = one.retained_bytes() + two.retained_bytes();
    let cache = PendingTextAnalyses::new(NonZeroU64::new(charge).unwrap());
    let all = TextPartition::Unpartitioned;
    assert!(cache.get(target(1), &all).is_none());

    cache.replace(
        target(1),
        &all,
        analyses(&[(1, &one), (2, &two)]),
        cache.now(),
    );
    assert_eq!(cache.held_bytes(), charge, "exactly the budget fits");
    let hits = cache.get(target(1), &all).unwrap();
    assert!(Arc::ptr_eq(&hits[&operation(2)], &two));
    assert!(Arc::ptr_eq(&hits[&operation(1)], &one));
    assert!(!hits.contains_key(&operation(9)));

    // A later selection without operation 1 (published) drops it, while
    // a search still holding the earlier snapshot keeps reading it.
    cache.replace(target(1), &all, analyses(&[(2, &two)]), cache.now());
    assert_eq!(found(&cache, target(1), &all, &[1, 2]), [false, true]);
    assert_eq!(cache.held_bytes(), two.retained_bytes());
    assert!(Arc::ptr_eq(&hits[&operation(1)], &one));
    // Another generation of the same index is a different queue.
    assert_eq!(found(&cache, target(2), &all, &[2]), [false]);

    // An empty selection leaves nothing cached.
    cache.replace(target(1), &all, HashMap::new(), cache.now());
    assert_eq!(cache.held_bytes(), 0);
    assert_eq!(cache.cached(target(1), &all), 0);
}

#[test]
fn a_selection_one_byte_past_the_budget_is_not_cached() {
    let (one, two) = (analysis("alpha beta"), analysis("gamma"));
    let charge = one.retained_bytes() + two.retained_bytes();
    let cache = PendingTextAnalyses::new(NonZeroU64::new(charge - 1).unwrap());
    let all = TextPartition::Unpartitioned;
    cache.replace(target(1), &all, analyses(&[(1, &one)]), cache.now());
    assert_eq!(cache.cached(target(1), &all), 1);
    // Replacing it with a selection one byte past the budget drops the
    // partition rather than keep a stale or partial selection.
    cache.replace(
        target(1),
        &all,
        analyses(&[(1, &one), (2, &two)]),
        cache.now(),
    );
    assert_eq!(cache.cached(target(1), &all), 0);
    assert_eq!(cache.held_bytes(), 0);
    assert!(cache.get(target(1), &all).is_none());
}

#[test]
fn partitions_are_cached_and_evicted_least_recently_used_first() {
    let text = analysis("alpha");
    let charge = text.retained_bytes();
    let cache = PendingTextAnalyses::new(NonZeroU64::new(2 * charge).unwrap());
    let (a, b, c) = (tenant("a"), tenant("b"), tenant("c"));
    cache.replace(target(1), &a, analyses(&[(1, &text)]), cache.now());
    cache.replace(target(1), &b, analyses(&[(2, &text)]), cache.now());
    // Tenant `a` is used after `b`, so `b` is the least recently used.
    assert_eq!(found(&cache, target(1), &a, &[1]), [true]);
    assert_eq!(found(&cache, target(1), &a, &[2]), [false], "per partition");
    cache.replace(target(1), &c, analyses(&[(3, &text)]), cache.now());
    assert_eq!(
        [&a, &b, &c].map(|partition| cache.cached(target(1), partition)),
        [1, 0, 1]
    );
    assert_eq!(cache.held_bytes(), 2 * charge);

    // A selection larger than the whole budget is never cached and
    // evicts nothing else.
    cache.replace(
        target(1),
        &b,
        analyses(&[(4, &text), (5, &text), (6, &text)]),
        cache.now(),
    );
    assert_eq!(
        [&a, &b, &c].map(|partition| cache.cached(target(1), partition)),
        [1, 0, 1]
    );
    // Replacing a cached partition releases its own bytes first, so a
    // selection of the whole budget evicts only the other partition.
    cache.replace(
        target(1),
        &a,
        analyses(&[(1, &text), (7, &text)]),
        cache.now(),
    );
    assert_eq!(
        [&a, &b, &c].map(|partition| cache.cached(target(1), partition)),
        [2, 0, 0]
    );
    assert_eq!(cache.held_bytes(), 2 * charge);
}

/// Partitions whose backlogs together exceed the budget keep what fits:
/// a replacement takes only the bytes it needs from the least recently
/// used partition, so alternating searches reanalyze only the excess,
/// and a partition left with nothing is dropped whole.
#[test]
fn a_replacement_sheds_only_the_excess_of_older_partitions() {
    let text = analysis("alpha");
    let charge = text.retained_bytes();
    let cache = PendingTextAnalyses::new(NonZeroU64::new(4 * charge).unwrap());
    let (a, b, c) = (tenant("a"), tenant("b"), tenant("c"));
    let three = |first: u128| analyses(&[(first, &text), (first + 1, &text), (first + 2, &text)]);
    cache.replace(target(1), &a, three(1), cache.now());
    cache.replace(target(1), &b, three(4), cache.now());
    assert_eq!(
        [&a, &b].map(|partition| cache.cached(target(1), partition)),
        [1, 3]
    );
    assert_eq!(cache.held_bytes(), 4 * charge);
    // The survivor of `a` is a subset of its selection, still reusable.
    let survivor = cache.get(target(1), &a).unwrap();
    assert!(survivor.keys().all(|id| (1..=3).contains(&id.get())));
    cache.replace(target(1), &a, three(1), cache.now());
    assert_eq!(
        [&a, &b].map(|partition| cache.cached(target(1), partition)),
        [3, 1]
    );
    assert_eq!(cache.held_bytes(), 4 * charge);

    // A partition that one analysis past the excess would empty is
    // dropped whole, though that frees more than needed.
    let long = analysis("alpha beta gamma delta");
    assert!(long.retained_bytes() > charge);
    let cache =
        PendingTextAnalyses::new(NonZeroU64::new(long.retained_bytes() + 2 * charge).unwrap());
    cache.replace(target(1), &b, analyses(&[(3, &long)]), cache.now());
    cache.replace(
        target(1),
        &a,
        analyses(&[(1, &text), (2, &text)]),
        cache.now(),
    );
    cache.replace(target(1), &c, analyses(&[(4, &text)]), cache.now());
    assert_eq!(
        [&a, &b, &c].map(|partition| cache.cached(target(1), partition)),
        [2, 0, 1]
    );
    assert_eq!(cache.held_bytes(), 3 * charge);
}

#[test]
fn forgetting_a_target_drops_every_partition_of_it_only() {
    let text = analysis("alpha");
    let charge = text.retained_bytes();
    let cache = PendingTextAnalyses::new(NonZeroU64::new(3 * charge).unwrap());
    let tenant = tenant("a");
    cache.replace(
        target(1),
        &TextPartition::Unpartitioned,
        analyses(&[(1, &text)]),
        cache.now(),
    );
    cache.replace(target(1), &tenant, analyses(&[(2, &text)]), cache.now());
    cache.replace(target(2), &tenant, analyses(&[(3, &text)]), cache.now());
    cache.forget(target(1));
    cache.forget(target(3));
    assert_eq!(cache.held_bytes(), charge);
    assert_eq!(cache.cached(target(1), &tenant), 0);
    assert_eq!(cache.cached(target(2), &tenant), 1);
    // The released bytes are reusable without evicting the survivor, and
    // the released recency stamps are never consulted again.
    cache.replace(
        target(1),
        &tenant,
        analyses(&[(4, &text), (5, &text)]),
        cache.now(),
    );
    assert_eq!(cache.held_bytes(), 3 * charge);
    assert_eq!(cache.cached(target(2), &tenant), 1);
    assert_eq!(found(&cache, target(1), &tenant, &[4, 5]), [true, true]);
    cache.replace(target(3), &tenant, analyses(&[(6, &text)]), cache.now());
    assert_eq!(cache.cached(target(2), &tenant), 0, "least recently used");
    assert_eq!(cache.held_bytes(), 3 * charge);
}

/// A selection read before its target was forgotten names operations
/// publication drained, so replacing with it afterwards caches nothing,
/// even for a target that had nothing cached; other targets and
/// selections read since cache as usual.
#[test]
fn a_selection_read_before_a_forget_is_never_cached() {
    let text = analysis("alpha");
    let charge = text.retained_bytes();
    let cache = PendingTextAnalyses::new(NonZeroU64::MAX);
    let all = TextPartition::Unpartitioned;
    let before = cache.now();
    cache.replace(target(1), &all, analyses(&[(1, &text)]), before);
    assert_eq!(cache.held_bytes(), charge);
    cache.forget(target(1));
    cache.forget(target(2));
    for drained in [target(1), target(2)] {
        cache.replace(drained, &all, analyses(&[(1, &text)]), before);
        assert_eq!(cache.cached(drained, &all), 0, "{drained:?}");
    }
    assert_eq!(cache.held_bytes(), 0);
    cache.replace(target(3), &all, analyses(&[(1, &text)]), before);
    assert_eq!(cache.cached(target(3), &all), 1, "another target");

    // A selection read after the forget caches, and a later one replaces
    // it as usual.
    let after = cache.now();
    cache.replace(target(1), &all, analyses(&[(2, &text)]), after);
    assert_eq!(found(&cache, target(1), &all, &[1, 2]), [false, true]);
    cache.forget(target(3));
    cache.replace(target(1), &all, analyses(&[(3, &text)]), after);
    assert_eq!(found(&cache, target(1), &all, &[2, 3]), [false, true]);
    assert_eq!(cache.held_bytes(), charge);
}

/// Past [`FORGOTTEN_TARGETS`] remembered forgets, every selection read
/// before the overflow counts as forgotten, whatever its target, so the
/// remembered forgets stay bounded without ever caching a drained one.
#[test]
fn forgetting_more_targets_than_remembered_refuses_every_earlier_read() {
    let text = analysis("alpha");
    let cache = PendingTextAnalyses::new(NonZeroU64::MAX);
    let all = TextPartition::Unpartitioned;
    let before = cache.now();
    (1..=FORGOTTEN_TARGETS as u64).for_each(|generation| cache.forget(target(generation)));
    assert_eq!(cache.state.lock().forgotten.len(), FORGOTTEN_TARGETS);
    let never_forgotten = target(FORGOTTEN_TARGETS as u64 + 2);
    cache.replace(never_forgotten, &all, analyses(&[(1, &text)]), before);
    assert_eq!(cache.cached(never_forgotten, &all), 1, "within the limit");

    let between = cache.now();
    cache.forget(target(FORGOTTEN_TARGETS as u64 + 1));
    assert_eq!(cache.state.lock().forgotten.len(), 1);
    for read in [before, between] {
        cache.replace(never_forgotten, &all, analyses(&[(2, &text)]), read);
        assert_eq!(found(&cache, never_forgotten, &all, &[1, 2]), [true, false]);
    }
    // Forgetting a remembered target again never overflows.
    cache.forget(target(FORGOTTEN_TARGETS as u64 + 1));
    let after = cache.now();
    cache.replace(never_forgotten, &all, analyses(&[(2, &text)]), after);
    assert_eq!(found(&cache, never_forgotten, &all, &[1, 2]), [false, true]);
}
