use std::num::{NonZeroU64, NonZeroUsize};

use super::*;
use crate::config::SearchIndexBackfillLimits;
use crate::encoding::v2::keys::{IndexEntity, IndexEntityStateKey, ScopedKey};
use crate::index_lifecycle::{IndexElementKind, IndexEntityId};

fn generation() -> DeltaGeneration {
    DeltaGeneration {
        scope: DataScope::LegacyUnscoped,
        index_id: IndexId::initial(),
        generation: IndexGenerationId::initial(),
    }
}

fn delta_key(entity_id: u64) -> Bytes {
    let generation = generation();
    super::super::scoped_index_key(
        generation.scope,
        ScopedKey::BuildDelta(IndexEntityStateKey {
            index_id: generation.index_id,
            generation: generation.generation,
            entity: IndexEntity {
                kind: IndexElementKind::Node,
                id: IndexEntityId::new(entity_id),
            },
        }),
    )
}

async fn put_delta(db: &slatedb::Db, entity_id: u64) {
    db.put(delta_key(entity_id), Bytes::from_static(b"delta"))
        .await
        .expect("delta row is written");
}

async fn delete_delta(db: &slatedb::Db, entity_id: u64) {
    db.delete(delta_key(entity_id))
        .await
        .expect("delta row is deleted");
}

/// Writes (`Some`) or deletes (`None`) many delta rows in one batch, so
/// a large backlog costs one commit rather than one per row.
async fn write_deltas(
    db: &slatedb::Db,
    entity_ids: impl IntoIterator<Item = u64>,
    value: Option<&'static [u8]>,
) {
    let mut batch = slatedb::WriteBatch::new();
    for entity_id in entity_ids {
        match value {
            Some(value) => batch.put(delta_key(entity_id), value),
            None => batch.delete(delta_key(entity_id)),
        }
    }
    db.write(batch).await.expect("delta rows are written");
}

fn record(ledgers: &DeltaLedgers, entity_ids: impl IntoIterator<Item = u64>) {
    let mut staged = StagedBuildDeltas::default();
    for entity_id in entity_ids {
        staged.push(generation(), delta_key(entity_id));
    }
    ledgers.record(staged);
}

async fn observe(
    ledgers: &DeltaLedgers,
    db: &slatedb::Db,
    limits: SearchIndexBatchLimits,
    reach: Reach,
) -> Vec<Bytes> {
    ledgers
        .observe(db, generation(), limits, reach)
        .await
        .expect("backlog is observed")
        .rows
        .into_keys()
        .collect()
}

fn keys(entity_ids: impl IntoIterator<Item = u64>) -> Vec<Bytes> {
    entity_ids.into_iter().map(delta_key).collect()
}

fn one_entity_limits() -> SearchIndexBatchLimits {
    SearchIndexBatchLimits::try_new(
        NonZeroUsize::MIN,
        NonZeroU64::new(1024 * 1024).expect("positive"),
        NonZeroU64::new(32).expect("positive"),
        NonZeroU64::new(1024 * 1024).expect("positive"),
        NonZeroU64::new(1024 * 1024).expect("positive"),
    )
    .expect("single-entity limits are consistent")
}

/// Once an observation has read the prefix, later ones read only the
/// ledger's keys: a delta committed behind it without a record (which
/// the contract forbids) stays unseen, which shows no rescan, until the
/// ledger is dropped and one full scan finds it.
#[tokio::test]
async fn observations_never_rescan_what_an_earlier_one_read() {
    let db = super::super::tests::test_db("delta-ledger-no-rescan").await;
    let ledgers = DeltaLedgers::default();
    let limits = SearchIndexBackfillLimits::default().batch();
    for entity_id in 1..=5 {
        put_delta(&db, entity_id).await;
    }
    assert_eq!(
        observe(&ledgers, &db, limits, Reach::Complete).await,
        keys(1..=5)
    );
    assert_eq!(ledgers.snapshot(generation()), Some((keys(1..=5), None)));

    for entity_id in 1..=3 {
        delete_delta(&db, entity_id).await;
    }
    put_delta(&db, 0).await;
    assert_eq!(
        observe(&ledgers, &db, limits, Reach::Complete).await,
        keys(4..=5),
        "reconciled deltas leave the ledger and nothing is rescanned"
    );
    assert_eq!(ledgers.snapshot(generation()), Some((keys(4..=5), None)));

    record(&ledgers, [0]);
    assert_eq!(
        observe(&ledgers, &db, limits, Reach::Complete).await,
        keys([0, 4, 5]),
        "a recorded delta is observed wherever it lies"
    );

    put_delta(&db, 9).await;
    ledgers.forget(generation());
    assert_eq!(ledgers.snapshot(generation()), None);
    assert_eq!(
        observe(&ledgers, &db, limits, Reach::Complete).await,
        keys([0, 4, 5, 9]),
        "a dropped ledger starts again from one full scan"
    );
    db.close().await.expect("test database closes");
}

/// An observation that stops at its reach covers the prefix only
/// through the last delta it read; the next one verifies those and
/// resumes the scan after them.
#[tokio::test]
async fn a_bounded_observation_resumes_after_the_last_delta_it_read() {
    let db = super::super::tests::test_db("delta-ledger-bounded").await;
    let ledgers = DeltaLedgers::default();
    let limits = one_entity_limits();
    for entity_id in 0..10 {
        put_delta(&db, entity_id).await;
    }
    let observed = ledgers
        .observe(&db, generation(), limits, Reach::Batches(2))
        .await
        .expect("backlog is observed");
    assert!(observed.exceeds(limits, 2));
    assert!(!observed.exceeds(limits, 3));
    assert_eq!(observed.rows.into_keys().collect::<Vec<_>>(), keys(0..3));
    assert_eq!(
        ledgers.snapshot(generation()),
        Some((keys(0..3), Some(Bound::Excluded(delta_key(2)))))
    );

    for entity_id in 0..3 {
        delete_delta(&db, entity_id).await;
    }
    assert_eq!(
        observe(&ledgers, &db, limits, Reach::Batches(2)).await,
        keys(3..6)
    );
    assert_eq!(
        ledgers.snapshot(generation()),
        Some((keys(3..6), Some(Bound::Excluded(delta_key(5)))))
    );
    assert_eq!(
        observe(&ledgers, &db, limits, Reach::Complete).await,
        keys(3..10)
    );
    assert_eq!(ledgers.snapshot(generation()), Some((keys(3..10), None)));
    db.close().await.expect("test database closes");
}

/// A key recorded after an observation began may have been committed
/// after that observation read it absent, so the observation keeps it;
/// one recorded before is forgotten once read absent.
#[tokio::test]
async fn an_absent_read_forgets_only_keys_recorded_before_it_began() {
    let db = super::super::tests::test_db("delta-ledger-record-race").await;
    let ledgers = DeltaLedgers::default();
    let limits = SearchIndexBackfillLimits::default().batch();
    put_delta(&db, 1).await;
    put_delta(&db, 2).await;
    observe(&ledgers, &db, limits, Reach::Complete).await;

    let observation = ledgers.begin(generation());
    record(&ledgers, [2]);
    ledgers.finish(observation, keys([1, 2]), Vec::new(), Unobserved::Nothing);
    assert_eq!(
        ledgers.snapshot(generation()),
        Some((keys([2]), None)),
        "the key recorded mid-observation survives its absent read"
    );
    let observation = ledgers.begin(generation());
    ledgers.finish(observation, keys([2]), Vec::new(), Unobserved::Nothing);
    assert_eq!(ledgers.snapshot(generation()), Some((Vec::new(), None)));
    db.close().await.expect("test database closes");
}

/// Only one of two overlapping observations advances the unobserved
/// rest, and an observation of a dropped ledger changes nothing, even
/// when a new ledger of the same generation exists.
#[test]
fn overlapping_and_stale_observations_stay_sound() {
    let ledgers = DeltaLedgers::default();
    let first = ledgers.begin(generation());
    let second = ledgers.begin(generation());
    ledgers.finish(second, Vec::new(), keys([1]), Unobserved::Nothing);
    ledgers.finish(
        first,
        Vec::new(),
        keys([0]),
        Unobserved::From(Bound::Excluded(delta_key(0))),
    );
    assert_eq!(
        ledgers.snapshot(generation()),
        Some((keys([0, 1]), None)),
        "the later finish adds what it read but keeps the advanced rest"
    );

    let stale = ledgers.begin(generation());
    ledgers.forget(generation());
    let fresh = ledgers.begin(generation());
    ledgers.finish(stale, Vec::new(), keys([7]), Unobserved::Nothing);
    assert_eq!(
        ledgers.snapshot(generation()),
        Some((Vec::new(), Some(Bound::Unbounded)))
    );
    ledgers.finish(fresh, Vec::new(), Vec::new(), Unobserved::Nothing);
    assert_eq!(ledgers.snapshot(generation()), Some((Vec::new(), None)));
}

/// A writer's mutation permit records the deltas staged on it when it is
/// released, and not before, so a step that takes the write fence finds
/// every committed delta recorded.
#[tokio::test]
async fn a_mutation_permit_records_its_deltas_before_a_fence_is_granted() {
    let gates = std::sync::Arc::new(crate::index_lifecycle::IndexScopeGates::default());
    let ledgers = gates.delta_ledgers();
    let observation = ledgers.begin(generation());
    ledgers.finish(observation, Vec::new(), Vec::new(), Unobserved::Nothing);
    let mut permit = gates.mutation_permit(generation().scope).await;
    let mut staged = StagedBuildDeltas::default();
    staged.push(generation(), delta_key(3));
    permit.stage_build_deltas(staged);
    assert_eq!(ledgers.snapshot(generation()), Some((Vec::new(), None)));
    let fenced = tokio::spawn({
        let gates = std::sync::Arc::clone(&gates);
        async move {
            let _fence = gates.write_fence_permit(generation().scope).await;
            gates.delta_ledgers().snapshot(generation())
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert!(!fenced.is_finished(), "the fence waits for the writer");
    drop(permit);
    assert_eq!(
        fenced.await.expect("fenced task joins"),
        Some((keys([3]), None))
    );
}

/// Records need a ledger: before the first observation the generation's
/// first scan finds every delta. A ledger grown past its capacity is
/// dropped instead of growing without bound.
#[test]
fn records_need_a_ledger_and_an_overfull_one_is_dropped() {
    let ledgers = DeltaLedgers::default();
    record(&ledgers, [1]);
    assert_eq!(ledgers.snapshot(generation()), None);

    let observation = ledgers.begin(generation());
    ledgers.finish(observation, Vec::new(), Vec::new(), Unobserved::Nothing);
    record(&ledgers, 0..u64::try_from(LEDGER_CAPACITY).expect("fits"));
    assert_eq!(
        ledgers.snapshot(generation()).map(|(keys, _)| keys.len()),
        Some(LEDGER_CAPACITY)
    );
    record(&ledgers, [u64::MAX]);
    assert_eq!(ledgers.snapshot(generation()), None);
    record(&ledgers, [2]);
    assert_eq!(ledgers.snapshot(generation()), None);
}

/// Observations copy ledger keys a chunk at a time, so writers of other
/// scopes never wait on a copy of a whole ledger, and they verify every
/// key of a ledger far larger than one chunk, including keys recorded
/// after they began.
#[tokio::test]
async fn observations_copy_and_verify_large_ledgers_a_chunk_at_a_time() {
    let db = super::super::tests::test_db("delta-ledger-chunks").await;
    let ledgers = DeltaLedgers::default();
    let limits = SearchIndexBackfillLimits::default().batch();
    let entities = u64::try_from(2 * VERIFY_CHUNK + 5).expect("fits");
    let chunk = u64::try_from(VERIFY_CHUNK).expect("fits");
    write_deltas(&db, 0..entities, Some(b"delta")).await;
    assert_eq!(
        observe(&ledgers, &db, limits, Reach::Complete).await,
        keys(0..entities)
    );

    let observation = ledgers.begin(generation());
    let Candidates::Chunk(first) = ledgers.candidates(&observation, Bound::Unbounded) else {
        panic!("a ledger with keys yields a chunk");
    };
    assert_eq!(first, keys(0..chunk), "one lock copies one chunk");
    record(&ledgers, [entities + 1]);
    let rest = std::iter::successors(Some(first), |chunk| {
        match ledgers.candidates(&observation, Bound::Excluded(chunk.last()?)) {
            Candidates::Chunk(next) => Some(next),
            Candidates::Exhausted => None,
            Candidates::Dropped => panic!("the ledger stays"),
        }
    })
    .skip(1)
    .collect::<Vec<_>>();
    assert!(rest.iter().all(|chunk| chunk.len() <= VERIFY_CHUNK));
    assert_eq!(
        rest.concat(),
        keys((chunk..entities).chain([entities + 1])),
        "a key recorded after the observation began is verified too"
    );
    ledgers.finish(observation, Vec::new(), Vec::new(), Unobserved::Nothing);

    write_deltas(&db, (0..entities).step_by(2), None).await;
    let pending = keys((1..entities).step_by(2));
    assert_eq!(
        observe(&ledgers, &db, limits, Reach::Complete).await,
        pending
    );
    assert_eq!(ledgers.snapshot(generation()), Some((pending, None)));
    assert_eq!(ledgers.key_count(), VERIFY_CHUNK + 2);
    db.close().await.expect("test database closes");
}

/// An observation whose ledger is dropped before it has verified every
/// key sees the drop, whether the ledger was crowded out, forgotten, or
/// forgotten and created again, and never mistakes the drop for the end
/// of its keys. Ledger ids are never reused.
#[test]
fn an_observation_sees_its_ledger_dropped() {
    let ledgers = DeltaLedgers::default();
    let observation = ledgers.begin(generation());
    ledgers.finish(observation, Vec::new(), Vec::new(), Unobserved::Nothing);
    let entities = u64::try_from(VERIFY_CHUNK + 1).expect("fits");
    record(&ledgers, 0..entities);
    let next =
        |observation: &Observation| ledgers.candidates(observation, Bound::Excluded(&delta_key(0)));

    let observation = ledgers.begin(generation());
    assert!(matches!(next(&observation), Candidates::Chunk(_)));
    ledgers.crowd_out(generation());
    assert_eq!(next(&observation), Candidates::Dropped);

    let observation = ledgers.begin(generation());
    assert_eq!(next(&observation), Candidates::Exhausted);
    ledgers.forget(generation());
    assert_eq!(next(&observation), Candidates::Dropped);

    let stale = ledgers.begin(generation());
    ledgers.forget(generation());
    let fresh = ledgers.begin(generation());
    assert_ne!(stale.ledger, fresh.ledger, "a new ledger gets a new id");
    assert_eq!(next(&stale), Candidates::Dropped);
    assert_eq!(next(&fresh), Candidates::Exhausted);
}

/// A complete observation whose ledger is evicted after it verified one
/// chunk, of a ledger that had read the whole prefix, still returns
/// every pending delta: it starts again from one scan of the prefix.
/// Before, it returned the one chunk as the whole backlog.
#[tokio::test]
async fn a_complete_observation_survives_its_ledger_being_evicted() {
    let db = super::super::tests::test_db("delta-ledger-evicted").await;
    let ledgers = DeltaLedgers::default();
    let limits = SearchIndexBackfillLimits::default().batch();
    let entities = u64::try_from(2 * VERIFY_CHUNK + 5).expect("fits");
    write_deltas(&db, 0..entities, Some(b"delta")).await;
    assert_eq!(
        observe(&ledgers, &db, limits, Reach::Complete).await,
        keys(0..entities)
    );
    assert_eq!(
        ledgers.snapshot(generation()),
        Some((keys(0..entities), None)),
        "the ledger read the whole prefix"
    );

    *ledgers.evict_after_chunk.lock() = Some(generation());
    assert_eq!(
        observe(&ledgers, &db, limits, Reach::Complete).await,
        keys(0..entities),
        "an evicted ledger never cuts the backlog short"
    );
    assert_eq!(
        *ledgers.evict_after_chunk.lock(),
        None,
        "the ledger was evicted"
    );

    // A bounded observation restarts the same way, from the start of
    // the prefix. A new handle holds no ledger the eviction filled.
    let one_entity = one_entity_limits();
    let ledgers = DeltaLedgers::default();
    observe(&ledgers, &db, limits, Reach::Complete).await;
    *ledgers.evict_after_chunk.lock() = Some(generation());
    let observed = ledgers
        .observe(
            &db,
            generation(),
            one_entity,
            Reach::Batches(VERIFY_CHUNK + 1),
        )
        .await
        .expect("backlog is observed");
    assert_eq!(
        *ledgers.evict_after_chunk.lock(),
        None,
        "the ledger was evicted"
    );
    assert!(observed.exceeds(one_entity, VERIFY_CHUNK + 1));
    assert_eq!(
        observed.rows.into_keys().collect::<Vec<_>>(),
        keys(0..=u64::try_from(VERIFY_CHUNK + 1).expect("fits"))
    );
    db.close().await.expect("test database closes");
}

/// An observation that would take its ledger past [`LEDGER_CAPACITY`]
/// drops it rather than grow it, and still returns what it read.
#[tokio::test]
async fn an_observation_drops_a_ledger_it_would_overfill() {
    let db = super::super::tests::test_db("delta-ledger-overfill").await;
    let ledgers = DeltaLedgers::default();
    let limits = SearchIndexBackfillLimits::default().batch();
    let entities = u64::try_from(LEDGER_CAPACITY + 1).expect("fits");
    write_deltas(&db, 0..entities, Some(b"delta")).await;
    assert_eq!(
        observe(&ledgers, &db, limits, Reach::Complete).await.len(),
        LEDGER_CAPACITY + 1
    );
    assert_eq!(ledgers.snapshot(generation()), None);
    assert_eq!(ledgers.key_count(), 0);

    write_deltas(&db, [entities - 1], None).await;
    assert_eq!(
        observe(&ledgers, &db, limits, Reach::Complete).await.len(),
        LEDGER_CAPACITY
    );
    assert_eq!(ledgers.key_count(), LEDGER_CAPACITY);
    db.close().await.expect("test database closes");
}

/// Batches large enough that a reach would pass [`LEDGER_CAPACITY`]
/// count to [`REACH_ROWS`] instead, so repeated bounded observations of
/// a large backlog keep their ledger rather than drop it and rescan.
#[tokio::test]
async fn a_reach_of_large_batches_keeps_its_ledger() {
    let db = super::super::tests::test_db("delta-ledger-large-reach").await;
    let ledgers = DeltaLedgers::default();
    let limits = SearchIndexBatchLimits::try_new(
        NonZeroUsize::new(LEDGER_CAPACITY).expect("positive"),
        NonZeroU64::MAX,
        NonZeroU64::MAX,
        NonZeroU64::MAX,
        NonZeroU64::MAX,
    )
    .expect("large-batch limits are consistent");
    let entities = u64::try_from(LEDGER_CAPACITY + 1).expect("fits");
    write_deltas(&db, 0..entities, Some(b"delta")).await;
    let observed = ledgers
        .observe(&db, generation(), limits, Reach::Batches(8))
        .await
        .expect("backlog is observed");
    assert_eq!(observed.rows.len(), REACH_ROWS + 1);
    assert!(observed.exceeds(limits, 8));
    assert!(observed.exceeds(limits, 1));
    assert_eq!(
        ledgers.key_count(),
        REACH_ROWS + 1,
        "the ledger keeps what one reach read"
    );
    db.close().await.expect("test database closes");
}

/// All ledgers of one handle together stay within [`LEDGERS_CAPACITY`]:
/// growing past it drops the largest ledger, whatever generation grew.
#[test]
fn every_ledger_together_stays_within_the_handle_capacity() {
    let ledgers = DeltaLedgers::default();
    let generations = (1..=5)
        .map(|index| DeltaGeneration {
            index_id: IndexId::new(index).expect("positive index id"),
            ..generation()
        })
        .collect::<Vec<_>>();
    for generation in &generations {
        let observation = ledgers.begin(*generation);
        ledgers.finish(observation, Vec::new(), Vec::new(), Unobserved::Nothing);
    }
    let fill = |generation: DeltaGeneration, entity_ids: std::ops::Range<u64>| {
        let mut staged = StagedBuildDeltas::default();
        entity_ids.for_each(|entity_id| staged.push(generation, delta_key(entity_id)));
        ledgers.record(staged);
    };
    let full = u64::try_from(LEDGER_CAPACITY).expect("fits");
    fill(generations[0], 0..full);
    fill(generations[1], 0..full - 1);
    fill(generations[2], 0..full - 1);
    fill(generations[3], 0..full - 1);
    fill(generations[4], 0..3);
    assert_eq!(ledgers.key_count(), LEDGERS_CAPACITY);
    assert!(generations
        .iter()
        .all(|generation| ledgers.snapshot(*generation).is_some()));

    fill(generations[4], 3..4);
    assert_eq!(
        ledgers.snapshot(generations[0]),
        None,
        "the largest ledger is dropped"
    );
    assert!(generations[1..]
        .iter()
        .all(|generation| ledgers.snapshot(*generation).is_some()));
    assert_eq!(ledgers.key_count(), LEDGERS_CAPACITY + 1 - LEDGER_CAPACITY);

    // Forgetting and observing keep the running count exact.
    ledgers.forget(generations[1]);
    let observation = ledgers.begin(generations[4]);
    ledgers.finish(observation, keys(0..2), Vec::new(), Unobserved::Nothing);
    assert_eq!(
        ledgers.key_count(),
        LEDGERS_CAPACITY + 1 - 2 * LEDGER_CAPACITY + 1 - 2
    );
}
