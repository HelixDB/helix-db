//! Contracts of the layer-0 beam search: what one step reads, when it ends,
//! how it treats missing and malformed rows, and what it returns for every
//! metric.

use std::sync::Arc;
use std::time::Duration;

use slatedb::{Db, IsolationLevel};

use super::*;
use crate::encoding::v2::keys::indexes::vector::{
    VectorEntryCandidateNodeKey, VectorKey, VectorLayer0NeighborsKey, VectorSimHashKey,
};
use crate::encoding::v2::values::indexes::vector::entry_candidate::encode_entry_candidate_layer;
use crate::encoding::v2::values::indexes::vector::simhash::encode_simhash;
use crate::search::vector::cache::store::{VectorMemoryPendingDirtyRows, VectorMemoryStoreBuilder};
use crate::search::vector::distance::{Cosine, Euclidean, Manhattan};
use crate::search::vector::seam::VectorSeam;
use crate::search::vector::storage::VectorWriteRows;
use crate::search::vector::test_support;
use crate::search::vector::test_support::read_fault::{FaultingRead, ReadFault};
use crate::search::vector::{
    encode_item, MeasuredVectorTransaction, SearchParams, VectorDistanceMetric, VectorIndexConfig,
};

/// Runs the layer-0 pass of a search that descended to `entry`, with the
/// cut a query of this metric has.
async fn layer0<D: Distance>(
    index: &VectorIndex<D>,
    read: &(impl DbReadOps + Send + Sync),
    query: &[f32],
    entry: NodeId,
    ef: usize,
) -> Result<(Vec<SearchResult>, SearchStats), HelixDbError> {
    let query = Item::<D>::new(query.to_vec());
    let mut stats = SearchStats::default();
    let Some(start) = index.layer0_start(read, &query, entry, &mut stats).await? else {
        return Ok((Vec::new(), stats));
    };
    let cut = FittedCut::for_query(
        || Ok(index.simhash_cache(query.vector.len())?.simhasher()),
        &query.vector,
        start.score(),
    )?;
    let results = index
        .search_layer0(read, &query, start, ef, cut, &mut stats)
        .await?;
    Ok((results, stats))
}

fn ids(results: &[SearchResult]) -> Vec<NodeId> {
    results.iter().map(|result| result.entity_id()).collect()
}

/// Stages one node exactly as given, its links included, and nothing else.
fn stage_node<D: Distance>(
    index: &VectorIndex<D>,
    txn: &MeasuredVectorTransaction<'_>,
    node: NodeId,
    vector: &[f32],
    links: &[NodeId],
) {
    let hash = index
        .simhash_cache(vector.len())
        .unwrap()
        .simhasher()
        .hash_from_slice(vector)
        .unwrap();
    txn.put(
        index
            .row_keyspace()
            .key(VectorKey::SimHash(VectorSimHashKey::new(index.id(), node))),
        encode_simhash(hash.bits()),
    )
    .unwrap();
    let rows = VectorWriteRows::new(txn, index.row_keyspace());
    rows.put_canonical_vector(
        &index.canonical_vector_key_from_simhash(node, hash),
        encode_item(&Item::<D>::new(vector.to_vec())),
    )
    .unwrap();
    rows.put_layer0_neighbors(node, links).unwrap();
}

/// A one-dimensional index over exactly these nodes and links.
async fn line_index(
    name: &str,
    nodes: &[(NodeId, f32, Vec<NodeId>)],
) -> (Db, VectorIndex<Euclidean>) {
    let db = test_support::memory_db(name).await;
    let index = test_support::index::<Euclidean>(name, 1);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    for (node, position, links) in nodes {
        stage_node(&index, &measured, *node, &[*position], links);
    }
    txn.commit().await.unwrap();
    (db, index)
}

/// One step expands the eight nearest candidates together, reads a neighbor
/// several of them name once, and the search ends at the first candidate a
/// full beam rules out.
#[tokio::test]
async fn steps_expand_eight_candidates_and_stop_at_a_full_beam() {
    // The entry at 100 names nodes 2..=21 at positions 2..=21. Each of those
    // names one far node of its own and node 50, the nearest of all.
    let mut nodes = vec![(1, 100.0, (2..=21).collect::<Vec<_>>())];
    for node in 2..=21_u64 {
        nodes.push((node, node as f32, vec![node + 100, 50, 1]));
        nodes.push((node + 100, node as f32 + 200.0, Vec::new()));
    }
    nodes.push((50, 1.0, vec![2, 3]));
    let (db, index) = line_index("layer0-steps", &nodes).await;

    let (results, stats) = layer0(&index, &db, &[0.0], 1, 8).await.unwrap();
    assert_eq!(ids(&results), [50, 2, 3, 4, 5, 6, 7, 8]);
    assert_eq!(
        stats,
        SearchStats {
            // The entry, the eight nearest of its twenty, then node 50 alone:
            // the ninth nearest is worse than the beam's worst by then.
            steps: 3,
            expansions: 1 + 8 + 1,
            neighbors_examined: 20 + 8 * 3 + 2,
            skipped: 0,
            // The entry's is read again beside its neighbors'.
            simhash_reads: 1 + 21 + 9,
            vector_reads: 1 + 20 + 9,
            batch_reads: 1 + 3 + 3 + 1,
            distance_computations: 1 + 20 + 9,
        }
    );

    // A beam nothing fills reads every reachable node.
    let (results, stats) = layer0(&index, &db, &[0.0], 1, 1_000).await.unwrap();
    assert_eq!(results.len(), nodes.len());
    assert!(results.is_sorted_by_key(|result| (result.score(), result.entity_id())));
    assert_eq!(stats.vector_reads, nodes.len());
    assert_eq!(stats.expansions, nodes.len());
}

/// A beam of one still walks to the nearest node, and equal scores are won by
/// the smaller node whatever order storage returns them in.
#[tokio::test]
async fn narrow_beams_and_ties_are_deterministic() {
    let chain = (1..=30_u64)
        .map(|node| (node, 31.0 - node as f32, vec![node + 1]))
        .take(29)
        .chain([(30, 1.0, Vec::new())])
        .collect::<Vec<_>>();
    let (db, index) = line_index("layer0-chain", &chain).await;
    let (results, stats) = layer0(&index, &db, &[0.0], 1, 1).await.unwrap();
    assert_eq!(ids(&results), [30]);
    assert_eq!(stats.steps, 30);

    let same = (1..=40_u64)
        .map(|node| {
            (
                node,
                5.0,
                (1..=40).rev().filter(|link| *link != node).collect(),
            )
        })
        .collect::<Vec<_>>();
    let (db, index) = line_index("layer0-ties", &same).await;
    for entry in [1, 17, 40] {
        let (results, _) = layer0(&index, &db, &[0.0], entry, 6).await.unwrap();
        assert_eq!(ids(&results), [1, 2, 3, 4, 5, 6], "entry {entry}");
    }
}

/// Indexes of no, one and two nodes, a node without a list, and links to
/// itself and repeated.
#[tokio::test]
async fn tiny_graphs_return_what_they_hold() {
    async fn check<D: Distance>(name: &str) {
        let db = test_support::memory_db(name).await;
        let index = test_support::searchable_index::<D>(name, 2);
        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        index
            .stage_create(
                &MeasuredVectorTransaction::new(&txn),
                VectorIndexConfig::new(index.name(), "embedding", 2),
            )
            .await
            .unwrap();
        for (nodes, vector) in [[1.0, 0.0], [0.0, 1.0], [0.5, 0.5]].into_iter().enumerate() {
            let results = index
                .search(&txn, &[1.0, 0.1], &SearchParams::new(5).unwrap())
                .await
                .unwrap();
            assert_eq!(results.len(), nodes, "{name}");
            test_support::upsert(
                &index,
                &MeasuredVectorTransaction::new(&txn),
                nodes as NodeId + 1,
                &vector,
                None,
            )
            .await
            .unwrap();
        }
        txn.rollback();
    }
    check::<Cosine>("layer0-tiny-cosine").await;
    check::<Euclidean>("layer0-tiny-euclidean").await;
    check::<Manhattan>("layer0-tiny-manhattan").await;

    let (db, index) = line_index(
        "layer0-odd-links",
        &[(1, 1.0, vec![1, 2, 2, 2]), (2, 2.0, vec![1])],
    )
    .await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    VectorWriteRows::new(&measured, index.row_keyspace())
        .delete_layer0_neighbors(2)
        .unwrap();
    let (results, stats) = layer0(&index, &measured, &[0.0], 1, 10).await.unwrap();
    assert_eq!(ids(&results), [1, 2]);
    assert_eq!(stats.vector_reads, 2);
}

/// Stored vectors in the fixture graphs.
const FIXTURE_NODES: u64 = 300;
/// Component count of every fixture vector.
const FIXTURE_DIMENSION: usize = 16;

/// Deterministic xorshift states, one per fixture vector component.
fn fixture_states(seed: u64) -> impl Iterator<Item = u64> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..FIXTURE_DIMENSION).map(move |_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    })
}

/// Deterministic xorshift vector whose components are multiples of `2^-7` in
/// `[-1, 1)`: the top 8 bits of each state.
///
/// The coarse grid keeps every kernel's arithmetic exact, so pinned scores do
/// not depend on which distance kernel the CPU selects: a component product,
/// squared difference or absolute difference is a multiple of `2^-14` below 4,
/// so every partial sum of 16 of them is a multiple of `2^-14` below `2^6` and
/// fits the 24-bit f32 significand. Scalar, SSE, AVX, NEON and FMA kernels then
/// all return the exact dot product, squared Euclidean or Manhattan distance,
/// in any summation order. Cosine norms are bit-identical on every kernel by
/// contract (see `Cosine::norm_no_header`), and the remaining cosine steps are
/// single correctly rounded operations.
fn fixture_vector(seed: u64) -> Vec<f32> {
    let vector = fixture_states(seed)
        .map(|state| (state >> 56) as f32 / 128.0 - 1.0)
        .collect::<Vec<_>>();
    assert!(
        vector.iter().any(|component| *component != 0.0),
        "fixture vectors must have a cosine norm"
    );
    vector
}

/// Builds one dense graph whose topology depends only on `D` and the seeds.
///
/// Layers come from the vector seed rather than the random layer selector,
/// so the graph, and therefore every search over it, is reproducible.
async fn fixture_index<D: Distance>(db: &Db, name: &str) -> test_support::TestVectorIndex<D> {
    let config =
        VectorIndexConfig::new(name, "embedding", FIXTURE_DIMENSION).with_ef_construction(48);
    let index = test_support::TestVectorIndex::<D>::new(test_support::configured_like::<D>(
        test_support::handle::<D>(
            name,
            crate::encoding::keys::scope::DataScope::LegacyUnscoped,
            FIXTURE_DIMENSION,
        ),
        &config,
    ));
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    index
        .stage_create(&MeasuredVectorTransaction::new(&txn), config)
        .await
        .unwrap();
    txn.commit().await.unwrap();
    let ml = crate::vector_model::parameters::default_ml_for_m(
        crate::search::vector::configuration::DEFAULT_HNSW_M,
    );
    let node_ids = (1..=FIXTURE_NODES).collect::<Vec<_>>();
    for chunk in node_ids.chunks(50) {
        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        let measured = MeasuredVectorTransaction::new(&txn);
        for &node_id in chunk {
            // A 24-bit draw: on the coarse component grid a zero draw, and so a
            // clamped, very tall layer, would be likely across 300 nodes.
            let uniform = fixture_states(node_id + 1_000_000)
                .next()
                .map(|state| (state >> 40) as f32 / (1_u64 << 24) as f32)
                .unwrap();
            test_support::upsert(
                &index,
                &measured,
                node_id,
                &fixture_vector(node_id),
                Some(
                    crate::search::vector::hnsw::randomness::select_layer_from_uniform(ml, uniform),
                ),
            )
            .await
            .unwrap();
        }
        txn.commit().await.unwrap();
    }
    index
}

/// Held-out queries followed by stored vectors that must find themselves.
fn fixture_queries() -> Vec<Vec<f32>> {
    (0..16)
        .map(|query| fixture_vector(10_000 + query))
        .chain([1, 97, 211, 300].map(fixture_vector))
        .collect()
}

/// FNV-1a over the ordered nodes and exact scores of every fixture query's
/// ten nearest under a beam of forty.
async fn fixture_digest<D: Distance>(name: &str) -> u64 {
    let db = test_support::memory_db(name).await;
    let index = fixture_index::<D>(&db, &format!("{name}-index")).await;
    let params = SearchParams::new(10).unwrap().with_ef(40).unwrap();
    let mut digest = 0xcbf2_9ce4_8422_2325_u64;
    for query in fixture_queries() {
        for result in index.search(&db, &query, &params).await.unwrap() {
            let score = result.score().get().to_bits();
            for byte in result
                .entity_id()
                .to_be_bytes()
                .into_iter()
                .chain(score.to_be_bytes())
            {
                digest = (digest ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
            }
        }
    }
    digest
}

/// Results, order and scores on one fixed graph per metric. A search that
/// expands one candidate at a time and reads every neighbor gives the same
/// digests.
#[tokio::test]
async fn fixture_results_are_pinned_for_every_metric() {
    assert_eq!(
        fixture_digest::<Cosine>("layer0-pins-cosine").await,
        5_869_749_692_236_373_293
    );
    assert_eq!(
        fixture_digest::<Euclidean>("layer0-pins-euclidean").await,
        3_174_486_334_564_820_607
    );
    assert_eq!(
        fixture_digest::<Manhattan>("layer0-pins-manhattan").await,
        17_297_090_838_744_619_760
    );
}

/// The counters add up to the keys the search asked storage for.
#[tokio::test]
async fn counters_match_the_keys_read() {
    async fn check<D: Distance>(name: &str) {
        let db = test_support::memory_db(name).await;
        let index = fixture_index::<D>(&db, &format!("{name}-index")).await;
        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        let entry = index
            .get_metadata(&txn)
            .await
            .unwrap()
            .unwrap()
            .entry_point
            .unwrap();
        let mut skipped = 0;
        for query in fixture_queries() {
            let seam = VectorSeam::armed();
            let measured = MeasuredVectorTransaction::with_hooks(&txn, seam.clone());
            let (results, stats) = layer0(&index, &measured, &query, entry, 20).await.unwrap();
            assert_eq!(results.len(), 20);
            assert_eq!(
                (stats.expansions + stats.simhash_reads + stats.vector_reads) as u64,
                seam.reads(),
                "{name}"
            );
            assert_eq!(stats.distance_computations, stats.vector_reads, "{name}");
            assert!(stats.batch_reads <= 1 + 3 * stats.steps, "{name}");
            // The cut waits for a full beam and enough samples.
            assert!(stats.skipped == 0 || stats.vector_reads > 32, "{name}");
            skipped += stats.skipped;
        }
        assert_eq!(
            skipped > 0,
            D::SEMANTICS.metric() == VectorDistanceMetric::Cosine,
            "{name}"
        );
    }
    check::<Cosine>("layer0-counters-cosine").await;
    check::<Euclidean>("layer0-counters-euclidean").await;
    check::<Manhattan>("layer0-counters-manhattan").await;
}

/// The same query over the same graph gives the same results and makes the
/// same judgments whether SimHashes come from storage, from the resident
/// cache, or from a cache that lost half of them.
#[tokio::test]
async fn storage_and_resident_hashes_agree() {
    async fn check<D: Distance>(name: &str) {
        let db = test_support::memory_db(name).await;
        let index = fixture_index::<D>(&db, &format!("{name}-index")).await;
        let entry = index
            .get_metadata(&db)
            .await
            .unwrap()
            .unwrap()
            .entry_point
            .unwrap();
        for (kept, every) in [("all", 1), ("half", 2)] {
            let mut store =
                VectorMemoryStoreBuilder::new(index.row_keyspace().scope(), index.id(), 1);
            for node in (1..=FIXTURE_NODES).filter(|node| node % every == 0) {
                let hash = index
                    .simhash_cache(FIXTURE_DIMENSION)
                    .unwrap()
                    .simhasher()
                    .hash_from_slice(&fixture_vector(node))
                    .unwrap();
                store.insert_simhash(node, hash);
            }
            let resident = test_support::index::<D>(index.name(), FIXTURE_DIMENSION)
                .with_managed_read_cache(
                    Arc::new(store.build()),
                    Arc::new(VectorMemoryPendingDirtyRows::default()),
                )
                .unwrap();
            for query in fixture_queries() {
                for ef in [1, 10, 100, 1_000] {
                    let (from_storage, storage) =
                        layer0(&index, &db, &query, entry, ef).await.unwrap();
                    let (from_memory, memory) =
                        layer0(&resident, &db, &query, entry, ef).await.unwrap();
                    let scored = |results: &[SearchResult]| {
                        results
                            .iter()
                            .map(|result| (result.entity_id(), result.score()))
                            .collect::<Vec<_>>()
                    };
                    assert_eq!(scored(&from_storage), scored(&from_memory), "{name} {kept}");
                    assert!(
                        memory.simhash_reads < storage.simhash_reads,
                        "{name} {kept}"
                    );
                    assert_eq!(
                        SearchStats {
                            simhash_reads: 0,
                            batch_reads: 0,
                            ..memory
                        },
                        SearchStats {
                            simhash_reads: 0,
                            batch_reads: 0,
                            ..storage
                        },
                        "{name} {kept}"
                    );
                }
            }
        }
    }
    check::<Cosine>("layer0-readers-cosine").await;
    check::<Euclidean>("layer0-readers-euclidean").await;
    check::<Manhattan>("layer0-readers-manhattan").await;
}

/// A cut saves reads but not at the price of results: against a search that
/// reads every neighbor, it keeps nearly all of the same nearest nodes, and
/// under a beam nothing fills it skips nothing.
#[tokio::test]
async fn the_cut_saves_reads_and_keeps_results() {
    let db = test_support::memory_db("layer0-cut").await;
    let index = fixture_index::<Cosine>(&db, "layer0-cut-index").await;
    let (mut kept, mut wanted, mut cut_reads, mut all_reads) = (0, 0, 0, 0);
    for query in (0..60).map(|query| fixture_vector(20_000 + query)) {
        let item = Item::<Cosine>::new(query.clone());
        let mut everything = SearchStats::default();
        let start = index
            .layer0_start(&db, &item, 1, &mut everything)
            .await
            .unwrap()
            .unwrap();
        let expected = index
            .search_layer0(&db, &item, start, 40, None, &mut everything)
            .await
            .unwrap();
        assert_eq!(everything.skipped, 0);
        let (results, stats) = layer0(&index, &db, &query, 1, 40).await.unwrap();
        let expected = ids(&expected)[..10].to_vec();
        kept += ids(&results)[..10]
            .iter()
            .filter(|node| expected.contains(node))
            .count();
        wanted += 10;
        cut_reads += stats.vector_reads;
        all_reads += everything.vector_reads;

        let (all, stats) = layer0(&index, &db, &query, 1, 1_000).await.unwrap();
        assert_eq!(all.len() as u64, FIXTURE_NODES);
        assert_eq!(stats.skipped, 0);
    }
    eprintln!("cut kept={kept}/{wanted} reads={cut_reads}/{all_reads}");
    assert!(kept * 100 >= wanted * 97, "kept {kept} of {wanted}");
    assert!(
        cut_reads * 100 <= all_reads * 90,
        "{cut_reads} of {all_reads} reads"
    );
}

/// What a neighbor is judged on: its own hash, the hash and score of the
/// nearest expanded node that names it, and only what the search has read. One
/// left unread is judged again when a later step names it.
///
/// The reference below makes each judgment from the whole graph in memory, one
/// neighbor at a time. The search must read the same vectors, skip as often
/// and return the same nodes.
#[tokio::test]
async fn neighbors_are_judged_on_the_nearest_node_that_names_them() {
    let db = test_support::memory_db("layer0-judged").await;
    let index = fixture_index::<Cosine>(&db, "layer0-judged-index").await;
    let caches = index.simhash_cache(FIXTURE_DIMENSION).unwrap();
    let mut graph = HashMap::new();
    for node in 1..=FIXTURE_NODES {
        let item = Item::<Cosine>::new(fixture_vector(node));
        let hash = item.vector.compute_simhash(caches.simhasher()).unwrap();
        let list = index.load_neighbors_layer0(&db, node).await.unwrap();
        graph.insert(node, (item, hash, list));
    }
    let (mut named_twice, mut read_after_skip) = (0, 0);
    for query in (0..40).map(|query| fixture_vector(30_000 + query)) {
        let item = Item::<Cosine>::new(query.clone());
        let candidate =
            |node| Candidate::try_new(node, Cosine::distance(&item, &graph[&node].0)).unwrap();
        for ef in [5, 10, 20, 40] {
            let start = candidate(1);
            let mut cut = FittedCut::<Cosine>::for_query(
                || Ok(caches.simhasher()),
                &item.vector,
                start.score(),
            )
            .unwrap()
            .unwrap();
            let (mut read, mut skipped) = (HashSet::from([1]), Vec::new());
            // Both nearest first.
            let (mut open, mut beam) = (vec![start], vec![start]);
            loop {
                let worst = beam.last().unwrap().score();
                let full = beam.len() == ef;
                let step = open
                    .iter()
                    .take(EXPANDED_PER_STEP)
                    .take_while(|next| !(full && next.score() > worst))
                    .copied()
                    .collect::<Vec<_>>();
                if step.is_empty() {
                    break;
                }
                open.drain(..step.len());
                let mut judged = HashSet::new();
                let mut reading = Vec::new();
                for from in &step {
                    for &node in &graph[&from.node_id].2 {
                        if read.contains(&node) {
                            continue;
                        }
                        if !judged.insert(node) {
                            named_twice += 1;
                            continue;
                        }
                        let naming = Naming {
                            hash: graph[&node].1,
                            from_hash: graph[&from.node_id].1,
                            from_score: from.score(),
                        };
                        if full && cut.rule(worst).is_some_and(|rule| rule.skips(&naming)) {
                            skipped.push(node);
                            continue;
                        }
                        read_after_skip += usize::from(skipped.contains(&node));
                        reading.push((
                            index.canonical_vector_key_from_simhash(node, naming.hash),
                            node,
                            naming,
                        ));
                    }
                }
                reading.sort_by(|left, right| left.0.physical_order(&right.0));
                for (_, node, naming) in reading {
                    read.insert(node);
                    let found = candidate(node);
                    cut.observe(&naming, found.score());
                    if beam.len() < ef || found < *beam.last().unwrap() {
                        open.push(found);
                        beam.push(found);
                        beam.sort();
                        beam.truncate(ef);
                    }
                }
                open.sort();
            }

            let (results, stats) = layer0(&index, &db, &query, 1, ef).await.unwrap();
            assert_eq!(
                ids(&results),
                beam.iter().map(|entry| entry.node_id).collect::<Vec<_>>()
            );
            assert_eq!(
                (stats.vector_reads, stats.skipped),
                (read.len(), skipped.len())
            );
        }
    }
    assert!(named_twice > 0 && read_after_skip > 0);
}

/// A search inside a write transaction sees what it staged; one on another
/// view does not.
#[tokio::test]
async fn searches_read_their_own_staged_writes() {
    async fn check<D: Distance>(name: &str) {
        let db = test_support::memory_db(name).await;
        let index = fixture_index::<D>(&db, &format!("{name}-index")).await;
        let query = fixture_vector(9_001);
        let params = SearchParams::new(5).unwrap();
        let before = index.search(&db, &query, &params).await.unwrap();

        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        let measured = MeasuredVectorTransaction::new(&txn);
        test_support::upsert(&index, &measured, 9_001, &query, Some(0))
            .await
            .unwrap();
        test_support::delete(&index, &measured, before[0].entity_id())
            .await
            .unwrap();
        let staged = ids(&index.search(&txn, &query, &params).await.unwrap());
        assert_eq!(staged[0], 9_001, "{name}");
        assert!(!staged.contains(&before[0].entity_id()), "{name}");
        assert_eq!(staged[1..], ids(&before)[1..], "{name}");
        assert_eq!(
            ids(&index.search(&db, &query, &params).await.unwrap()),
            ids(&before),
            "{name}"
        );
        txn.rollback();
    }
    check::<Cosine>("layer0-staged-cosine").await;
    check::<Euclidean>("layer0-staged-euclidean").await;
    check::<Manhattan>("layer0-staged-manhattan").await;
}

/// A search whose read never answers stops at its caller's deadline, and the
/// handle and view it used answer the next search.
#[tokio::test]
async fn a_dropped_search_leaves_its_view_usable() {
    let db = test_support::memory_db("layer0-dropped").await;
    let index = fixture_index::<Cosine>(&db, "layer0-dropped-index").await;
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let query = fixture_vector(9_001);
    let params = SearchParams::new(5).unwrap();
    let expected = index.search(&txn, &query, &params).await.unwrap();

    let stalled = FaultingRead::new(&txn, ReadFault::StalledMultiGet);
    let deadline = Duration::from_millis(20);
    assert!(
        tokio::time::timeout(deadline, index.search(&stalled, &query, &params))
            .await
            .is_err()
    );
    assert_eq!(
        ids(&index.search(&txn, &query, &params).await.unwrap()),
        ids(&expected)
    );
}

/// A neighbor whose score is no number fails the search instead of taking a
/// place in the beam.
#[tokio::test]
async fn a_score_that_overflows_fails_the_search() {
    let (db, index) = line_index(
        "layer0-overflow",
        &[(1, 1.0, vec![2]), (2, f32::MAX, Vec::new())],
    )
    .await;
    assert!(layer0(&index, &db, &[0.0], 1, 10).await.is_err());
}

/// The node and hash key of `node`'s stored vector.
async fn vector_key(
    index: &VectorIndex<Cosine>,
    read: &(impl DbReadOps + Send + Sync),
    node: NodeId,
) -> CanonicalVectorRowKey {
    index
        .resolve_required_canonical_vector_key_counted(read, node, "locating a fixture vector")
        .await
        .unwrap()
        .0
}

/// A missing entry vector sends the search to the highest live entry
/// candidate, and an index without one returns nothing.
#[tokio::test]
async fn a_stale_entry_point_is_replaced_or_the_search_is_empty() {
    let db = test_support::memory_db("layer0-stale-entry").await;
    let index = fixture_index::<Cosine>(&db, "layer0-stale-entry-index").await;
    let query = fixture_vector(9_001);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let entry = index
        .get_metadata(&measured)
        .await
        .unwrap()
        .unwrap()
        .entry_point
        .unwrap();
    let rows = VectorWriteRows::new(&measured, index.row_keyspace());
    // Candidates above every live one, each unusable in its own way: a
    // malformed layer row, none, another layer's, and no vector.
    rows.put_entry_candidate(9_096, 40).unwrap();
    let node_key = |node| {
        index.row_keyspace().key(VectorKey::EntryCandidateNode(
            VectorEntryCandidateNodeKey::new(index.id(), node),
        ))
    };
    measured
        .put(node_key(9_096), Bytes::from_static(b"corrupt"))
        .unwrap();
    rows.put_entry_candidate(9_095, 39).unwrap();
    rows.delete_entry_candidate_node(9_095).unwrap();
    rows.put_entry_candidate(9_094, 38).unwrap();
    measured
        .put(node_key(9_094), encode_entry_candidate_layer(7))
        .unwrap();
    rows.put_entry_candidate(9_093, 36).unwrap();

    let expected = layer0(&index, &measured, &query, entry, 300)
        .await
        .unwrap()
        .0;
    let entry_key = vector_key(&index, &measured, entry).await;
    rows.delete_canonical_vector(&entry_key).unwrap();
    let (results, stats) = layer0(&index, &measured, &query, entry, 300).await.unwrap();
    assert!(results.len() >= 299 && !ids(&results).contains(&entry));
    assert_eq!(
        ids(&results)[..5],
        ids(&expected)
            .into_iter()
            .filter(|node| *node != entry)
            .take(5)
            .collect::<Vec<_>>()
    );
    assert!(stats.vector_reads > stats.distance_computations);
    let faulting = FaultingRead::new(&measured, ReadFault::Scan);
    assert!(
        layer0(&index, &faulting, &query, entry, 10).await.is_err(),
        "a failed look for another entry is not an empty index"
    );
    txn.rollback();

    let empty = test_support::index::<Cosine>("layer0-no-entry-index", FIXTURE_DIMENSION);
    let (results, stats) = layer0(&empty, &db, &query, 999, 10).await.unwrap();
    assert!(results.is_empty());
    assert_eq!((stats.steps, stats.vector_reads), (0, 0));
}

/// A neighbor whose vector row is missing is passed over; a missing hash and
/// any malformed row fail the search.
#[tokio::test]
async fn missing_vectors_are_skipped_and_broken_rows_fail() {
    let db = test_support::memory_db("layer0-broken-rows").await;
    let index = fixture_index::<Cosine>(&db, "layer0-broken-rows-index").await;
    let query = fixture_vector(9_001);
    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let entry = index
        .get_metadata(&txn)
        .await
        .unwrap()
        .unwrap()
        .entry_point
        .unwrap();
    let neighbors = index.load_neighbors_layer0(&txn, entry).await.unwrap();
    assert!(!neighbors.is_empty());
    txn.rollback();
    let list_key =
        index
            .row_keyspace()
            .key(VectorKey::Layer0Neighbors(VectorLayer0NeighborsKey::new(
                index.id(),
                entry,
            )));
    let hash_key = index
        .row_keyspace()
        .key(VectorKey::SimHash(VectorSimHashKey::new(
            index.id(),
            neighbors[0],
        )));

    /// One way to break the rows a search from the entry reads first.
    #[derive(Debug, Clone, Copy)]
    enum Broken {
        EntryVector,
        List,
        NeighborHash,
        NeighborHashMissing,
        NeighborVector,
    }
    for broken in [
        Broken::EntryVector,
        Broken::List,
        Broken::NeighborHash,
        Broken::NeighborHashMissing,
        Broken::NeighborVector,
    ] {
        let txn = db.begin(IsolationLevel::Snapshot).unwrap();
        let measured = MeasuredVectorTransaction::new(&txn);
        let rows = VectorWriteRows::new(&measured, index.row_keyspace());
        let corrupt = Bytes::from_static(b"corrupt");
        match broken {
            Broken::EntryVector => rows
                .put_canonical_vector(&vector_key(&index, &measured, entry).await, corrupt)
                .unwrap(),
            Broken::List => measured.put(list_key.clone(), corrupt).unwrap(),
            Broken::NeighborHash => measured.put(hash_key.clone(), corrupt).unwrap(),
            Broken::NeighborHashMissing => rows.delete_simhash(neighbors[0]).unwrap(),
            Broken::NeighborVector => rows
                .put_canonical_vector(&vector_key(&index, &measured, neighbors[0]).await, corrupt)
                .unwrap(),
        }
        let error = layer0(&index, &measured, &query, entry, 10)
            .await
            .expect_err("a broken row fails the search");
        if let Broken::NeighborHashMissing = broken {
            assert!(matches!(
                error,
                HelixDbError::InvariantViolation(message) if message.contains("missing simhash")
            ));
        }
        txn.rollback();
    }

    let txn = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&txn);
    let rows = VectorWriteRows::new(&measured, index.row_keyspace());
    for neighbor in &neighbors {
        rows.delete_canonical_vector(&vector_key(&index, &measured, *neighbor).await)
            .unwrap();
    }
    let (results, stats) = layer0(&index, &measured, &query, entry, 10).await.unwrap();
    assert_eq!(ids(&results), [entry]);
    assert_eq!(stats.vector_reads, 1 + neighbors.len());
    assert_eq!(stats.distance_computations, 1);

    for fault in [ReadFault::Point, ReadFault::MultiGet] {
        let faulting = FaultingRead::new(&measured, fault);
        assert!(layer0(&index, &faulting, &query, entry, 10).await.is_err());
    }
}
