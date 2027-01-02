//! Workers scoring distances never change what publication stores.
//!
//! Each seed applies one random script of inserts, near and far re-embeddings,
//! and deletes to several databases, publishing it under random budgets that
//! split the queue into attempts: one plans alone, the others beside workers.
//! Every database must then hold byte-identical vector rows. Layers are
//! deterministic, so any wrong distance surfaces as a different neighbor row.
//! Planning budgets small enough to evict between entities make the planner
//! reload rows its attempt changed, which it must never take from the graph.

use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

use slatedb::object_store::memory::InMemory;

use super::overlay_tests::{add, delete, update};
use super::publication::{PublicationOutcome, QueuePublisher};
use super::publication_tests::{batch_limits, install_vector, unpartitioned_vector_rows};
use super::soak_tests::Rng;
use super::tests::{open, publisher_with_presearch, queued, target};
use crate::config::{
    DbConfig, IndexOperationQueueTuning, SearchIndexBackfillLimits, VectorIndexDefinition,
};
use crate::encoding::v2::values::indexes::operation_queue::QueueFamily;
use crate::index_lifecycle::ValidatedDynamicIndexDefinition;
use crate::search::vector::VectorDistanceMetric;
use crate::HelixDB;

const SEEDS: u64 = 4;
const ROUNDS: usize = 6;
const WRITES_PER_ROUND: usize = 60;
/// Output budgets that split a round into attempts of different sizes.
const OUTPUT_OPERATIONS: [u64; 4] = [1024, 2048, 4096, 8192];

/// One write of a script, addressing documents by creation order.
#[derive(Debug, Clone, Copy)]
enum Write {
    Insert([f32; 2]),
    Embed(usize, [f32; 2]),
    Delete(usize),
}

/// How a run plans.
#[derive(Debug, Clone, Copy)]
enum Planning {
    Alone,
    /// Beside workers, as production does.
    Racing(usize),
    /// Replaying a complete memo for every insert.
    Replaying(usize),
    /// Replaying, while every other attempt fails to start its workers and
    /// plans alone.
    Flaky(usize),
}

impl Planning {
    fn workers(self) -> Option<NonZeroUsize> {
        match self {
            Self::Alone => None,
            Self::Racing(workers) | Self::Replaying(workers) | Self::Flaky(workers) => {
                NonZeroUsize::new(workers)
            }
        }
    }
}

/// Every way a run plans beside workers.
const ALL: [Planning; 4] = [
    Planning::Racing(2),
    Planning::Replaying(1),
    Planning::Replaying(2),
    Planning::Flaky(2),
];

/// One round of writes and the output budget that publishes it.
#[derive(Debug, Clone)]
struct Round {
    writes: Vec<Write>,
    output_operations: u64,
}

fn point(rng: &mut Rng) -> [f32; 2] {
    let cluster = rng.below(8) as f32;
    [
        cluster * 10.0 + rng.below(1_000) as f32 / 500.0,
        cluster * -7.0 + rng.below(1_000) as f32 / 500.0,
    ]
}

/// Draws a script whose ids are valid however earlier writes ran.
fn script(seed: u64) -> Vec<Round> {
    let mut rng = Rng(seed);
    let mut live = (0..40).collect::<Vec<usize>>();
    let mut created = 40;
    (0..ROUNDS)
        .map(|round| {
            let writes = (0..WRITES_PER_ROUND)
                .map(|_| match rng.below(10) {
                    _ if round == 0 => Write::Insert(point(&mut rng)),
                    0..=3 => {
                        live.push(created);
                        created += 1;
                        Write::Insert(point(&mut rng))
                    }
                    4..=8 => {
                        let document = live[rng.below(live.len())];
                        Write::Embed(document, point(&mut rng))
                    }
                    _ => {
                        let position = rng.below(live.len());
                        Write::Delete(live.swap_remove(position))
                    }
                })
                .collect::<Vec<_>>();
            if round == 0 {
                created = 60;
                live = (0..60).collect();
            }
            Round {
                writes,
                output_operations: OUTPUT_OPERATIONS[rng.below(OUTPUT_OPERATIONS.len())],
            }
        })
        .collect()
}

async fn drain(publisher: &QueuePublisher, db: &HelixDB) {
    let target = target(db, QueueFamily::Vector).await;
    for _ in 0..10_000 {
        match publisher.publish_once(target).await.unwrap() {
            PublicationOutcome::Empty => return,
            PublicationOutcome::Published { .. }
            | PublicationOutcome::Trimmed
            | PublicationOutcome::Retry => {}
            outcome @ (PublicationOutcome::Discarded { .. }
            | PublicationOutcome::Deferred
            | PublicationOutcome::Blocked
            | PublicationOutcome::Stalled) => {
                panic!("publication did not progress: {outcome:?}")
            }
        }
    }
    panic!("publication never drained");
}

/// Runs `rounds`, returning the vector rows after each and the distance
/// lookups its planners served from a memo.
async fn run(
    name: &str,
    rounds: &[Round],
    metric: VectorDistanceMetric,
    planning: Planning,
    planning_budget: Option<NonZeroU64>,
) -> (Vec<Vec<(bytes::Bytes, bytes::Bytes)>>, u64) {
    let config = queued(IndexOperationQueueTuning::default());
    let config = match planning_budget {
        Some(bytes) => config.with_search_index_backfill_limits(
            SearchIndexBackfillLimits::default().with_vector_build_cache_bytes(bytes),
        ),
        None => config,
    };
    let db = open(name, Arc::new(InMemory::new()), config).await;
    match metric {
        VectorDistanceMetric::Euclidean => install_vector(&db, None).await,
        metric @ (VectorDistanceMetric::Cosine | VectorDistanceMetric::Manhattan) => {
            let definition =
                VectorIndexDefinition::new_node("Doc", "embedding", 2, metric).unwrap();
            db.install_index_for_tests(
                ValidatedDynamicIndexDefinition::try_from(definition).unwrap(),
            )
            .await
            .unwrap();
        }
    }
    let mut ids = Vec::new();
    let mut rows = Vec::with_capacity(rounds.len());
    for round in rounds {
        for write in &round.writes {
            match *write {
                Write::Insert(embedding) => ids.push(add(&db, embedding, "doc", None).await),
                Write::Embed(document, embedding) => {
                    update(&db, ids[document], embedding, "doc").await;
                }
                Write::Delete(document) => delete(&db, ids[document]).await,
            }
        }
        let publisher = publisher_with_presearch(
            &db,
            batch_limits(8 * 1024 * 1024, round.output_operations),
            DbConfig::new()
                .search_index_backfill()
                .active_text_mutation(),
            planning.workers(),
        );
        let seam = publisher.planning_cache().seam();
        match planning {
            Planning::Alone | Planning::Racing(_) => {}
            Planning::Replaying(_) => seam.search().set_await_workers(true),
            Planning::Flaky(_) => {
                seam.alternate_presearch_starts();
                seam.search().set_await_workers(true);
            }
        }
        drain(&publisher, &db).await;
        rows.push(unpartitioned_vector_rows(&db).await);
    }
    let [served, _] = db
        .index_queue_publisher()
        .expect("the writer runs a publisher")
        .planning_cache()
        .seam()
        .search()
        .replayed_lookups();
    db.close().await.unwrap();
    (rows, served)
}

async fn assert_identical(
    seeds: std::ops::Range<u64>,
    metric: VectorDistanceMetric,
    label: &str,
    plannings: &[Planning],
    planning_budget: Option<NonZeroU64>,
) -> u64 {
    let mut served = 0;
    for seed in seeds {
        let rounds = script(seed.wrapping_mul(0x9E37) ^ 0x5EED);
        let (alone, _) = run(
            &format!("{label}-alone-{seed}"),
            &rounds,
            metric,
            Planning::Alone,
            None,
        )
        .await;
        assert!(alone.iter().any(|rows| !rows.is_empty()));
        for &planning in plannings {
            let name = format!("{label}-{planning:?}-{seed}");
            let (beside, replayed) = run(&name, &rounds, metric, planning, planning_budget).await;
            served += replayed;
            for (round, (expected, actual)) in alone.iter().zip(&beside).enumerate() {
                assert!(
                    expected == actual,
                    "seed {seed} round {round}: rows differ under {planning:?}"
                );
            }
        }
    }
    served
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn euclidean_graphs_are_identical_with_and_without_workers() {
    let replayed = assert_identical(
        0..SEEDS,
        VectorDistanceMetric::Euclidean,
        "euclidean",
        &ALL,
        None,
    )
    .await;
    assert!(replayed > 0, "no planner replayed a distance");
}

// The longest comparisons are split by seed or budget, so they run in parallel.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cosine_graphs_are_identical_with_and_without_workers_for_the_first_seeds() {
    assert_identical(
        0..SEEDS / 2,
        VectorDistanceMetric::Cosine,
        "cosine",
        &ALL,
        None,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cosine_graphs_are_identical_with_and_without_workers_for_the_last_seeds() {
    assert_identical(
        SEEDS / 2..SEEDS,
        VectorDistanceMetric::Cosine,
        "cosine",
        &ALL,
        None,
    )
    .await;
}

async fn assert_identical_while_evicting(budget_kib: u64) {
    assert_identical(
        0..SEEDS,
        VectorDistanceMetric::Euclidean,
        &format!("evicting-{budget_kib}"),
        &[Planning::Replaying(2), Planning::Flaky(2)],
        Some(NonZeroU64::new(budget_kib * 1024).unwrap()),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graphs_are_identical_when_planning_evicts_between_entities_at_16_kib() {
    assert_identical_while_evicting(16).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graphs_are_identical_when_planning_evicts_between_entities_at_64_kib() {
    assert_identical_while_evicting(64).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn graphs_are_identical_when_planning_evicts_between_entities_at_256_kib() {
    assert_identical_while_evicting(256).await;
}

#[tokio::test]
async fn a_single_threaded_runtime_runs_workers_too() {
    let rounds = script(7);
    let (alone, _) = run(
        "current-thread-alone",
        &rounds,
        VectorDistanceMetric::Euclidean,
        Planning::Alone,
        None,
    )
    .await;
    let (beside, _) = run(
        "current-thread-beside",
        &rounds,
        VectorDistanceMetric::Euclidean,
        Planning::Replaying(2),
        None,
    )
    .await;
    assert!(alone == beside, "rows differ on a current-thread runtime");
}

/// A worker's descent is the insert's own: an insert published alone, which
/// changes nothing its beams read before they finish, finds in the memo its
/// worker captured every neighbor distance its beams look up, on every layer
/// they search. A beam scores its starts directly, outside the memo, so a
/// worker that starts a beam elsewhere shows only through the neighbors the
/// insert's beam then expands and the worker's never did.
///
/// The graph makes those differ. At 32 dimensions a beam of sixteen, the
/// narrowest construction width a stored definition takes, reaches little
/// beyond what its starts lead to.
/// A layer multiplier of one puts about one insert in three on layer 1 or
/// above and one in seven on layer 2 or above, so many inserts start a lower
/// layer from the four nearest nodes of the layer above, and each insert on
/// layer 0 alone starts it from the four nearest of layer 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lone_insert_replays_every_distance_its_beams_look_up() {
    const DIMENSION: usize = 32;
    let config = queued(IndexOperationQueueTuning::default());
    let db = open("presearch-lone-insert", Arc::new(InMemory::new()), config).await;
    let definition = VectorIndexDefinition::new_node(
        "Doc",
        "embedding",
        DIMENSION,
        VectorDistanceMetric::Euclidean,
    )
    .unwrap()
    .with_m(4)
    .unwrap()
    .with_ef_construction(16)
    .unwrap()
    .with_ml(1.0)
    .unwrap();
    db.install_index_for_tests(ValidatedDynamicIndexDefinition::try_from(definition).unwrap())
        .await
        .unwrap();
    let mut rng = Rng(23);
    let mut embedding = || {
        (0..DIMENSION)
            .map(|_| rng.below(1_000) as f32 / 500.0 - 1.0)
            .collect::<Vec<_>>()
    };
    let publisher = |workers| {
        publisher_with_presearch(
            &db,
            batch_limits(8 * 1024 * 1024, 8192),
            DbConfig::new()
                .search_index_backfill()
                .active_text_mutation(),
            workers,
        )
    };
    for _ in 0..400 {
        add(&db, embedding(), "doc", None).await;
    }
    drain(&publisher(None), &db).await;

    for _ in 0..48 {
        add(&db, embedding(), "doc", None).await;
        let lone = publisher(NonZeroUsize::new(1));
        let seam = lone.planning_cache().seam().search();
        let before = seam.replayed_lookups();
        seam.set_await_workers(true);
        drain(&lone, &db).await;
        seam.set_await_workers(false);
        let after = seam.replayed_lookups();
        let [served, missed] = [after[0] - before[0], after[1] - before[1]];
        assert!(served > 0, "the insert replayed its worker's memo");
        assert_eq!(
            missed, 0,
            "the insert looked up a distance its worker never scored"
        );
    }
    db.close().await.unwrap();
}
