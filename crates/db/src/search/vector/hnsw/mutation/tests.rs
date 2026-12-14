use std::collections::HashMap;
use std::sync::Arc;

use proptest::prelude::*;
use slatedb::object_store::memory::InMemory;
use slatedb::IsolationLevel;

use super::*;
use crate::encoding::v2::keys::indexes::vector::{VectorEntryCandidateNodeKey, VectorKey};
use crate::search::vector::distance::Euclidean;

fn session_identity(
    scope: crate::encoding::v2::keys::scope::DataScope,
    physical_index_id: u64,
) -> VectorGenerationIdentity {
    VectorGenerationIdentity::try_new(
        scope,
        7,
        format!("vector-session-{physical_index_id}"),
        physical_index_id,
        NonZeroU64::new(3).unwrap(),
        11,
        crate::index_lifecycle::IndexElementKind::Node,
        crate::search::vector::VectorDimension::try_new(2).unwrap(),
    )
    .unwrap()
}

async fn session_test_db(name: &str) -> Arc<slatedb::Db> {
    Arc::new(
        slatedb::Db::open(name, Arc::new(InMemory::new()))
            .await
            .unwrap(),
    )
}

/// Builds a canonical present-row value for concise transition fixtures.
fn neighbors(owner: NodeId, nodes: Vec<NodeId>) -> NeighborRowValue {
    let limit = NeighborDegreeLimit::try_new(8).unwrap();
    NeighborRowValue::Present(NeighborSet::try_from_canonical(owner, limit, nodes).unwrap())
}

/// Minimal independent state used to check the production cache transition table.
#[derive(Debug, Clone)]
struct ReferenceNeighbor {
    original: Option<NeighborRowValue>,
    current: NeighborRowValue,
    last_touch: u64,
}

impl ReferenceNeighbor {
    /// Creates the reference equivalent of one storage-proven clean row.
    fn clean(current: NeighborRowValue, last_touch: u64) -> Self {
        Self {
            original: None,
            current,
            last_touch,
        }
    }

    /// Applies the reference first-stage/restage rule.
    fn stage(&mut self, staged: NeighborRowValue, last_touch: u64) {
        if self.original.is_none() {
            self.original = Some(self.current.clone());
        }
        self.current = staged;
        self.last_touch = last_touch;
    }

    /// Applies the reference successful-flush transition.
    fn mark_flushed(&mut self) {
        self.original = None;
    }

    /// Reports whether the reference row requires a flush.
    fn is_dirty(&self) -> bool {
        self.original.is_some()
    }
}

/// Maps a compact generated token to a valid absent or present row value.
fn generated_value(owner: NodeId, token: u8) -> NeighborRowValue {
    if token == 0 {
        return NeighborRowValue::KnownAbsent;
    }
    neighbors(owner, vec![NodeId::from(token) + 100])
}

/// Selects the oldest reference row of the requested state.
fn reference_oldest(rows: &HashMap<NodeId, ReferenceNeighbor>, dirty: bool) -> Option<NodeId> {
    rows.iter()
        .filter(|(_, cached)| cached.is_dirty() == dirty)
        .min_by_key(|(node_id, cached)| (cached.last_touch, **node_id))
        .map(|(node_id, _)| *node_id)
}

/// Compares every observable production row and eviction choice with the model.
fn assert_matches_reference(
    cache: &MutationOpCache<crate::search::vector::distance::Cosine>,
    rows: &HashMap<NodeId, ReferenceNeighbor>,
) {
    assert_eq!(cache.neighbor_count(), rows.len());
    assert_recency_is_consistent(cache);
    let expected_payload: usize = rows
        .values()
        .map(|cached| {
            neighbor_payload_bytes(0, &cached.current).unwrap()
                + cached
                    .original
                    .as_ref()
                    .map(|original| neighbor_payload_bytes(0, original).unwrap())
                    .unwrap_or(0)
        })
        .sum();
    assert_eq!(cache.retained_payload_bytes().unwrap(), expected_payload);
    for node_id in 1..=4 {
        let row =
            MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, node_id);
        match (cache.neighbor(row), rows.get(&node_id)) {
            (Some(actual), Some(expected)) => {
                assert_eq!(actual.current(), &expected.current);
                assert_eq!(actual.original(), expected.original.as_ref());
                assert_eq!(actual.is_dirty(), expected.is_dirty());
                assert_eq!(actual.last_touch(), CacheSequence(expected.last_touch));
            }
            (None, None) => {}
            (actual, expected) => panic!(
                "production/reference cache presence differs: {actual:?} versus {expected:?}"
            ),
        }
    }
    assert_eq!(
        cache.oldest_clean_neighbor(),
        reference_oldest(rows, false).map(|node_id| {
            MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, node_id)
        })
    );
    assert_eq!(
        cache.oldest_dirty_neighbor(),
        reference_oldest(rows, true).map(|node_id| {
            MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, node_id)
        })
    );
    assert_eq!(
        cache.neighbor_rows.oldest().map(|(_, row)| row),
        rows.iter()
            .min_by_key(|(node_id, cached)| (cached.last_touch, **node_id))
            .map(|(node_id, _)| {
                MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, *node_id)
            }),
        "session eviction takes the least recent row, clean or dirty"
    );
}

/// Asserts that every recency order of `cache` agrees with its values.
///
/// Each order sorts, starts current, lists every value exactly once among
/// its current entries and the values past its horizon, and stays within
/// its compaction and allocation bounds; the dirty set holds exactly the
/// dirty rows at their recency.
fn assert_recency_is_consistent<D: Distance>(cache: &MutationOpCache<D>) {
    fn check<K: Copy + Ord + core::hash::Hash + core::fmt::Debug, V: Touched>(
        map: &RecencyMap<K, V>,
    ) {
        assert!(map
            .order
            .iter()
            .zip(map.order.iter().skip(1))
            .all(|(older, newer)| older < newer));
        assert!(map.order.len() <= 2 * map.len());
        assert!(map.order.capacity() <= 4 * map.len().max(1));
        let current = map
            .oldest_first()
            .map(|(key, value)| (value.last_touch(), key))
            .collect::<Vec<_>>();
        let mut expected = map
            .iter()
            .map(|(key, value)| (value.last_touch(), *key))
            .collect::<Vec<_>>();
        expected.sort_unstable();
        assert_eq!(current, expected);
        assert_eq!(map.oldest(), expected.first().copied());
    }
    check(&cache.items);
    check(&cache.neighbor_rows);
    check(&cache.simhashes);
    let dirty = cache
        .neighbor_rows
        .iter()
        .filter(|(_, cached)| cached.is_dirty())
        .map(|(row, cached)| (cached.last_touch(), *row))
        .collect::<BTreeSet<_>>();
    assert_eq!(cache.dirty_neighbor_recency, dirty);
}

#[test]
fn row_identity_and_sequence_preserve_closed_components() {
    let row = NeighborRowId::new(HnswLayer::from_deployed(3), VectorEntityId::Node(42));
    assert_eq!(row.layer().number(), 3);
    assert_eq!(row.entity(), VectorEntityId::Node(42));

    let first = CacheSequence::initial();
    assert!(first < first.checked_next().unwrap());
    assert_eq!(CacheSequence(u64::MAX).checked_next(), None);
}

#[test]
fn staging_and_flushing_preserve_the_first_original() {
    let first = CacheSequence::initial();
    let second = first.checked_next().unwrap();
    let third = second.checked_next().unwrap();
    let original = neighbors(1, vec![2]);
    let restaged = neighbors(1, vec![3, 4]);
    let mut cached = CachedNeighbor::clean(original.clone(), first);

    cached.stage(NeighborRowValue::KnownAbsent, second);
    assert_eq!(cached.original(), Some(&original));
    assert_eq!(cached.current(), &NeighborRowValue::KnownAbsent);

    cached.stage(restaged.clone(), third);
    assert_eq!(cached.original(), Some(&original));
    assert_eq!(cached.current(), &restaged);
    assert_eq!(cached.last_touch(), third);

    cached.mark_flushed();
    assert_eq!(cached.original(), None);
    assert_eq!(cached.current(), &restaged);
}

#[test]
fn known_absent_is_distinct_from_an_empty_present_row() {
    let empty = neighbors(7, Vec::new());
    assert_ne!(NeighborRowValue::KnownAbsent, empty);
}

#[test]
fn bounded_oldest_selection_uses_recency_and_state() {
    let mut cache = MutationOpCache::<crate::search::vector::distance::Cosine>::default();
    let first = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 1);
    let second = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 2);
    let third = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 3);
    cache.install_loaded_neighbor(first, neighbors(1, vec![4]));
    cache.install_loaded_neighbor(second, neighbors(2, vec![4]));
    cache
        .stage_loaded_neighbor(first, neighbors(1, vec![5]))
        .unwrap();
    cache.install_loaded_neighbor(third, neighbors(3, vec![4]));
    cache
        .stage_loaded_neighbor(third, neighbors(3, vec![5]))
        .unwrap();

    assert_eq!(cache.oldest_clean_neighbor(), Some(second));
    assert_eq!(cache.oldest_dirty_neighbor(), Some(first));
}

#[test]
fn sequence_rollover_renumbers_without_reversing_recency() {
    let mut cache = MutationOpCache::<crate::search::vector::distance::Cosine>::default();
    let first = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 1);
    let second = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 2);
    cache.install_loaded_neighbor(first, neighbors(1, vec![3]));
    cache.install_loaded_neighbor(second, neighbors(2, vec![3]));
    cache.next_touch = CacheSequence(u64::MAX);

    cache
        .stage_loaded_neighbor(first, neighbors(1, vec![4]))
        .unwrap();
    cache
        .stage_loaded_neighbor(second, neighbors(2, vec![4]))
        .unwrap();

    assert_eq!(cache.oldest_dirty_neighbor(), Some(first));
    assert!(
        cache.neighbor(first).unwrap().last_touch() < cache.neighbor(second).unwrap().last_touch()
    );
}

#[test]
fn neighbor_state_transitions_do_not_mutate_the_item_cache() {
    let mut cache = MutationOpCache::<crate::search::vector::distance::Cosine>::default();
    let row = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 1);
    cache.put_item(0, 1, None, 0);

    cache.install_loaded_neighbor(row, neighbors(1, vec![2]));
    cache
        .stage_loaded_neighbor(row, neighbors(1, vec![3]))
        .unwrap();
    cache.mark_neighbor_flushed(row);
    cache.remove_neighbor(row);

    assert!(cache.item_is_known_absent(0, 1));
    assert_eq!(cache.item_count(), 1);
}

#[test]
fn retained_payload_accounting_tracks_replacement_flush_and_invalidation() {
    let mut cache = MutationOpCache::<crate::search::vector::distance::Cosine>::default();
    let row = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(0, 1);
    let present = neighbors(1, vec![2]);
    let neighbor_bytes = neighbor_payload_bytes(0, &present).unwrap();

    cache.put_item(0, 1, None, 11);
    cache.put_item(0, 1, None, 7);
    cache.put_simhash(1, Some(crate::search::vector::SimHash::from_bits(9)));
    assert_eq!(
        cache.retained_payload_bytes().unwrap(),
        7 + core::mem::size_of::<u64>()
    );

    cache.install_loaded_neighbor(row, NeighborRowValue::KnownAbsent);
    cache.stage_loaded_neighbor(row, present).unwrap();
    assert_eq!(
        cache.retained_payload_bytes().unwrap(),
        7 + core::mem::size_of::<u64>() + neighbor_bytes
    );
    cache.mark_neighbor_flushed(row);
    assert_eq!(
        cache.retained_payload_bytes().unwrap(),
        7 + core::mem::size_of::<u64>() + neighbor_bytes
    );

    cache.put_simhash(1, None);
    cache.remove_neighbor(row);
    cache.remove_item(0, 1);
    assert_eq!(cache.retained_payload_bytes().unwrap(), 0);
}

/// Nodes of the replay graph; [`replay_layer`] puts some on upper layers.
const REPLAY_NODES: NodeId = 24;

/// Distinct vector of replay-graph node `node_id`. Nodes 2, 7, 12, 17,
/// and 22 have a `0.0` first component.
fn replay_vector(node_id: NodeId) -> [f32; 2] {
    [
        (node_id % 5) as f32 - 2.0,
        (node_id / 5) as f32 * 0.5 + 0.25,
    ]
}

/// Layer of replay-graph node `node_id`.
const fn replay_layer(node_id: NodeId) -> u16 {
    match node_id % 7 {
        2 | 5 => 1,
        4 => 2,
        _ => 0,
    }
}

/// Every committed row of `db`, by key.
async fn committed_rows(db: &slatedb::Db) -> BTreeMap<bytes::Bytes, bytes::Bytes> {
    let mut rows = db.scan::<std::ops::RangeFull>(..).await.unwrap();
    let mut committed = BTreeMap::new();
    while let Some(row) = rows.next().await.unwrap() {
        committed.insert(row.key, row.value);
    }
    committed
}

/// Opens `name` with the replay graph committed through `session`.
async fn replay_graph(
    name: &str,
    session: &mut VectorBuildSession<Euclidean>,
) -> (Arc<slatedb::Db>, VectorIndex<Euclidean>) {
    let handle =
        crate::search::vector::ValidatedVectorGenerationHandle::create_current::<Euclidean>(
            session_identity(
                crate::encoding::v2::keys::scope::DataScope::LegacyUnscoped,
                91,
            ),
        )
        .unwrap();
    let index = VectorIndex::<Euclidean>::from_generation(&handle);
    let db = session_test_db(name).await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    index
        .stage_create(
            &measured,
            crate::search::vector::VectorIndexConfig::new(handle.physical_name(), "embedding", 2),
        )
        .await
        .unwrap();
    for node_id in 0..REPLAY_NODES {
        index
            .stage_known_fresh_at_layer_with_session(
                &measured,
                node_id,
                &replay_vector(node_id),
                replay_layer(node_id),
                FreshVectorBuildProof::for_test(),
                session,
            )
            .await
            .unwrap();
        session.flush_all(&measured).unwrap();
        session.admit_entity();
    }
    transaction.commit().await.unwrap();
    (db, index)
}

fn replay_session() -> VectorBuildSession<Euclidean> {
    VectorBuildSession::new(NonZeroU64::new(1 << 20).unwrap())
}

/// Replaying every node's exact vector at its layer, through the session
/// that built the graph, a cold session, and a one-off cache, attempts no
/// write and leaves the building session's entries as they were.
#[tokio::test]
async fn replayed_upserts_stage_no_row_and_leave_the_session_untouched() {
    let mut session = replay_session();
    let (db, index) = replay_graph("vector-replay-skip", &mut session).await;
    let committed = committed_rows(&db).await;
    let footprint = |session: &VectorBuildSession<Euclidean>| {
        (
            session.item_count(),
            session.neighbor_count(),
            session.simhash_count(),
            session.retained_bytes().unwrap(),
        )
    };
    let built = footprint(&session);
    let mut cold = replay_session();
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    // Any attempted write, even a blind delete, fails its upsert.
    measured.fail_next_write();
    for node_id in 0..REPLAY_NODES {
        let (vector, layer) = (replay_vector(node_id), replay_layer(node_id));
        index
            .stage_upsert_at_layer_with_session(&measured, node_id, &vector, layer, &mut session)
            .await
            .unwrap();
        index
            .stage_upsert_at_layer_with_session(&measured, node_id, &vector, layer, &mut cold)
            .await
            .unwrap();
        index
            .stage_upsert_at_layer(&measured, node_id, &vector, layer)
            .await
            .unwrap();
    }
    session.flush_all(&measured).unwrap();
    cold.flush_all(&measured).unwrap();

    let measurement = measured.measurement().unwrap();
    assert_eq!(
        (measurement.operations(), measurement.encoded_bytes()),
        (0, 0)
    );
    assert!(!session.has_dirty_neighbors());
    assert_eq!(footprint(&session), built);
    transaction.commit().await.unwrap();
    assert_eq!(committed_rows(&db).await, committed);
}

/// An upsert that differs from the stored node in its vector bytes, even
/// only in the sign of a zero, or in its layer writes exactly what
/// deleting the node and then inserting the replacement writes: the path
/// every upsert took before replays were recognized.
#[tokio::test]
async fn upserts_that_change_the_node_write_what_delete_then_insert_writes() {
    for (node_id, vector, layer) in [
        // A new vector at the node's layer.
        (9, [4.5, -1.5], replay_layer(9)),
        // The node's vector one layer up.
        (9, replay_vector(9), replay_layer(9) + 1),
        // An upper-layer node's vector at layer zero.
        (4, replay_vector(4), 0),
        // `-0.0` where the node holds `0.0`.
        (7, [-0.0, replay_vector(7)[1]], replay_layer(7)),
    ] {
        let mut upserted_session = replay_session();
        let (upserted, index) = replay_graph("vector-replay-changed", &mut upserted_session).await;
        let mut replaced_session = replay_session();
        let (replaced, _) = replay_graph("vector-replay-reference", &mut replaced_session).await;
        assert_eq!(
            committed_rows(&upserted).await,
            committed_rows(&replaced).await
        );

        let transaction = upserted.begin(IsolationLevel::Snapshot).unwrap();
        let measured = MeasuredVectorTransaction::new(&transaction);
        index
            .stage_upsert_at_layer_with_session(
                &measured,
                node_id,
                &vector,
                layer,
                &mut upserted_session,
            )
            .await
            .unwrap();
        upserted_session.flush_all(&measured).unwrap();
        assert!(measured.measurement().unwrap().operations() > 0);
        transaction.commit().await.unwrap();

        let transaction = replaced.begin(IsolationLevel::Snapshot).unwrap();
        let measured = MeasuredVectorTransaction::new(&transaction);
        index
            .stage_delete_with_build_session(&measured, node_id, &mut replaced_session)
            .await
            .unwrap();
        index
            .stage_upsert_at_layer_with_session(
                &measured,
                node_id,
                &vector,
                layer,
                &mut replaced_session,
            )
            .await
            .unwrap();
        replaced_session.flush_all(&measured).unwrap();
        transaction.commit().await.unwrap();

        assert_eq!(
            committed_rows(&upserted).await,
            committed_rows(&replaced).await,
            "node {node_id} upserted as {vector:?} at layer {layer}"
        );
        let stored = index.get_item(upserted.as_ref(), node_id).await.unwrap();
        assert_eq!(
            stored.unwrap().vector.as_bytes(),
            UnalignedVector::<f32>::from_slice(&vector).as_bytes()
        );
    }
}

/// Without a selected layer, an upsert of the node's exact vector still
/// replaces it.
#[tokio::test]
async fn upserts_at_a_random_layer_always_replace_the_node() {
    let mut session = replay_session();
    let (db, index) = replay_graph("vector-replay-random-layer", &mut session).await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    index
        .insert_with_measured_transaction(
            &measured,
            9,
            &replay_vector(9),
            VectorInsertContract::Upsert,
            None,
        )
        .await
        .unwrap();
    assert!(measured.measurement().unwrap().operations() > 0);
}

/// A replay whose entry-candidate row is missing or corrupt takes the
/// full path, which restores the row.
#[tokio::test]
async fn replays_without_a_valid_entry_candidate_row_restore_it() {
    let node_id = 4;
    for corrupt in [false, true] {
        let mut session = replay_session();
        let (db, index) = replay_graph("vector-replay-entry-candidate", &mut session).await;
        let key = index.row_keyspace().key(VectorKey::EntryCandidateNode(
            VectorEntryCandidateNodeKey::new(index.id(), node_id),
        ));
        let damage = db.begin(IsolationLevel::Snapshot).unwrap();
        if corrupt {
            damage.put(&key, b"not a layer").unwrap();
        } else {
            damage.delete(&key).unwrap();
        }
        damage.commit().await.unwrap();

        let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
        let measured = MeasuredVectorTransaction::new(&transaction);
        index
            .stage_upsert_at_layer_with_session(
                &measured,
                node_id,
                &replay_vector(node_id),
                replay_layer(node_id),
                &mut session,
            )
            .await
            .unwrap();
        session.flush_all(&measured).unwrap();
        assert!(measured.measurement().unwrap().operations() > 0);
        assert_eq!(
            VectorWriteRows::new(&measured, index.row_keyspace())
                .entry_candidate_layer(node_id)
                .await
                .unwrap(),
            EntryCandidateLayerRow::Present(replay_layer(node_id))
        );
    }
}

#[test]
fn targeted_invalidation_removes_every_layer_of_exactly_one_node() {
    type Cache = MutationOpCache<crate::search::vector::distance::Cosine>;
    let mut cache = Cache::default();
    for (layer, node_id) in [(0, 1), (3, 1), (5, 1), (0, 2), (5, 2), (3, 3)] {
        cache.put_item(layer, node_id, None, 8);
        cache.install_loaded_neighbor(
            Cache::node_row_id(layer, node_id),
            NeighborRowValue::KnownAbsent,
        );
    }
    cache.record_neighbor_change(Cache::node_row_id(3, 1));
    cache.record_neighbor_change(Cache::node_row_id(0, 2));

    cache.invalidate_items(1);
    cache.invalidate_neighbors(1);

    for layer in 0..=5 {
        assert!(!cache.items.contains_key(&(layer, 1)));
        assert!(!cache.contains_neighbor(Cache::node_row_id(layer, 1)));
    }
    for (layer, node_id) in [(0, 2), (5, 2), (3, 3)] {
        assert!(cache.item_is_known_absent(layer, node_id));
        assert!(cache.contains_neighbor(Cache::node_row_id(layer, node_id)));
    }
    assert_eq!(cache.item_count(), 3);
    assert_eq!(cache.neighbor_count(), 3);
    assert_recency_is_consistent(&cache);
    assert_eq!(cache.retained_payload_bytes().unwrap(), 3 * 8);
    assert_eq!(
        cache
            .finish_entity_changes()
            .into_iter()
            .collect::<Vec<_>>(),
        vec![Cache::node_row_id(0, 2)]
    );
}

#[tokio::test]
async fn build_session_budget_charges_entry_overhead_and_evicts_least_recent() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    let identity = session_identity(DataScope::LegacyUnscoped, 81);
    let per_simhash = VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES + core::mem::size_of::<u64>();
    let namespace = VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES;
    let mut session = VectorBuildSession::<Cosine>::new(
        NonZeroU64::new(u64::try_from(namespace + per_simhash * 3).unwrap()).unwrap(),
    );
    let mut cache = session.take_cache(&identity, 8, 4).unwrap();
    for node_id in 1..=5 {
        cache.put_simhash(
            node_id,
            Some(crate::search::vector::SimHash::from_bits(node_id)),
        );
    }
    // Touching node 1 leaves nodes 2 and 3 as the least recently used.
    assert!(cache.simhash(1).is_some());
    session.restore_cache(identity.clone(), cache);
    assert_eq!(
        session.retained_bytes().unwrap(),
        namespace + per_simhash * 5
    );
    assert_eq!(
        session.retained_payload_bytes().unwrap(),
        5 * core::mem::size_of::<u64>()
    );

    let db = session_test_db("vector-build-session-byte-budget").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    session
        .enforce_limits(&MeasuredVectorTransaction::new(&transaction))
        .unwrap();

    assert_eq!(
        session.retained_bytes().unwrap(),
        namespace + per_simhash * 3
    );
    let cache = session.caches.get(&identity).unwrap();
    for evicted in [2, 3] {
        assert!(!cache.simhashes.contains_key(&evicted));
    }
    for kept in [1, 4, 5] {
        assert!(cache.simhashes.contains_key(&kept));
    }
    assert_eq!(session.stats().simhash_evictions(), 2);
}

#[tokio::test]
async fn build_session_class_counts_scale_with_the_budget() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    let db = session_test_db("vector-build-session-class-counts").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    let identity = session_identity(DataScope::LegacyUnscoped, 82);
    let entries = VECTOR_BUILD_SIMHASH_CACHE_LIMIT + VECTOR_BUILD_ITEM_CACHE_LIMIT;
    // 16 MiB keeps more SimHashes than the old per-step class cap. 1 MiB
    // holds their bytes too, but caps the class at one entry per KiB.
    for (budget, kept) in [(16 << 20, entries), (1 << 20, 1 << 10)] {
        let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(budget).unwrap());
        let mut cache = session.take_cache(&identity, 8, 4).unwrap();
        for node_id in 0..u64::try_from(entries).unwrap() {
            cache.put_simhash(
                node_id,
                Some(crate::search::vector::SimHash::from_bits(node_id)),
            );
        }
        session.restore_cache(identity.clone(), cache);
        assert!(session.retained_bytes().unwrap() <= usize::try_from(budget).unwrap());

        session.enforce_limits(&measured).unwrap();

        assert_eq!(session.simhash_count(), kept);
        assert_eq!(
            session.stats().simhash_evictions(),
            u64::try_from(entries - kept).unwrap()
        );
        let cache = session.caches.get(&identity).unwrap();
        assert!(cache
            .simhashes
            .contains_key(&u64::try_from(entries - 1).unwrap()));
        assert_eq!(
            cache.simhashes.contains_key(&0),
            kept == entries,
            "the least recently used SimHashes go first"
        );
    }
}

#[test]
fn build_session_rebinds_its_budget_without_evicting() {
    use crate::search::vector::distance::Cosine;

    let per_simhash = VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES + core::mem::size_of::<u64>();
    let full = VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES + 10 * per_simhash;
    let mut session =
        VectorBuildSession::<Cosine>::with_test_simhashes(NonZeroU64::new(1 << 20).unwrap(), 10);
    let share = full - per_simhash;
    assert!(!session.exceeds_limits());
    session.set_max_retained_bytes(NonZeroU64::new(u64::try_from(share).unwrap()).unwrap());
    assert_eq!(session.max_payload_bytes(), share);
    assert_eq!(
        session.max_simhashes,
        share / VECTOR_BUILD_SESSION_BUDGET_BYTES_PER_ENTRY,
        "class caps scale with the rebound budget"
    );
    assert_eq!(session.simhash_count(), 10, "rebinding evicts nothing");
    assert_eq!(session.retained_bytes().unwrap(), full);
    assert!(session.exceeds_limits());

    // The next eviction honours the rebound byte budget and class caps.
    session.shrink_to(usize::MAX).unwrap();
    assert_eq!(session.simhash_count(), session.max_simhashes);
    assert!(session.retained_bytes().unwrap() <= share);
    assert!(!session.exceeds_limits());
    assert_session_bookkeeping(&session);

    // A budget whose bytes still fit can lower a class cap below the count.
    let mut session =
        VectorBuildSession::<Cosine>::with_test_simhashes(NonZeroU64::new(1 << 20).unwrap(), 10);
    let dense = 8 * VECTOR_BUILD_SESSION_BUDGET_BYTES_PER_ENTRY;
    assert!(full <= dense);
    session.set_max_retained_bytes(NonZeroU64::new(u64::try_from(dense).unwrap()).unwrap());
    assert!(
        session.exceeds_limits(),
        "10 SimHashes exceed a cap of 8 within the byte budget"
    );
    session.shrink_to(usize::MAX).unwrap();
    assert_eq!(session.simhash_count(), 8);
    assert_eq!(session.stats().simhash_evictions(), 2);
    assert!(!session.exceeds_limits());
    session.set_max_retained_bytes(NonZeroU64::new(1 << 20).unwrap());
    assert!(
        !session.exceeds_limits(),
        "a larger budget only loosens limits"
    );
}

#[test]
fn build_session_reports_each_exceeded_limit() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    let identity = session_identity(DataScope::LegacyUnscoped, 87);
    let session = |max_bytes: usize, max_items, max_neighbors, max_simhashes| {
        let mut session = VectorBuildSession::<Cosine>::with_test_limits(
            NonZeroU64::new(u64::try_from(max_bytes).unwrap()).unwrap(),
            max_items,
            max_neighbors,
            max_simhashes,
        );
        let mut cache = session.take_cache(&identity, 8, 4).unwrap();
        for node_id in [1, 2] {
            cache.put_item(0, node_id, None, 8);
            cache.put_simhash(node_id, None);
            cache.install_loaded_neighbor(
                MutationOpCache::<Cosine>::node_row_id(0, node_id),
                NeighborRowValue::KnownAbsent,
            );
        }
        session.restore_cache(identity.clone(), cache);
        session
    };
    let charged = session(1 << 20, 2, 2, 2).retained_bytes().unwrap();

    for (max_bytes, max_items, max_neighbors, max_simhashes, exceeds) in [
        (charged, 2, 2, 2, false),
        (charged - 1, 2, 2, 2, true),
        (charged, 1, 2, 2, true),
        (charged, 2, 1, 2, true),
        (charged, 2, 2, 1, true),
    ] {
        let mut session = session(max_bytes, max_items, max_neighbors, max_simhashes);
        assert_eq!(
            session.exceeds_limits(),
            exceeds,
            "{max_bytes} bytes, caps {max_items}/{max_neighbors}/{max_simhashes}"
        );
        // Exactly an exceeded limit makes the next eviction pass evict.
        session.shrink_to(usize::MAX).unwrap();
        let stats = session.stats();
        assert_eq!(
            stats.item_evictions() + stats.neighbor_evictions() + stats.simhash_evictions() > 0,
            exceeds
        );
        assert!(!session.exceeds_limits());
    }
}

#[test]
fn build_session_shrinks_clean_state_without_a_transaction() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    let per_simhash = VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES + core::mem::size_of::<u64>();
    let full = VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES + 10 * per_simhash;
    let mut session =
        VectorBuildSession::<Cosine>::with_test_simhashes(NonZeroU64::new(1 << 20).unwrap(), 10);
    assert_eq!(session.retained_bytes().unwrap(), full);

    session.shrink_to(full - per_simhash).unwrap();
    assert_eq!(session.simhash_count(), 9);
    assert!(
        session
            .caches
            .values()
            .all(|cache| !cache.simhashes.contains_key(&0)),
        "the least recently used SimHash goes first"
    );
    session.shrink_to(0).unwrap();
    assert!(session.caches.is_empty());
    assert_eq!(session.retained_bytes().unwrap(), 0);
    assert_eq!(session.stats().simhash_evictions(), 10);

    // A dirty row cannot be evicted without a transaction to flush it.
    let identity = session_identity(DataScope::LegacyUnscoped, 85);
    let row = MutationOpCache::<Cosine>::node_row_id(0, 1);
    let mut dirty = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 20).unwrap());
    let mut cache = dirty.take_cache(&identity, 8, 4).unwrap();
    cache.install_loaded_neighbor(row, NeighborRowValue::KnownAbsent);
    cache
        .stage_loaded_neighbor(row, neighbors(1, vec![2]))
        .unwrap();
    dirty.restore_cache(identity.clone(), cache);
    assert!(matches!(
        dirty.shrink_to(0),
        Err(HelixDbError::InvariantViolation(_))
    ));
    assert!(
        dirty
            .caches
            .get(&identity)
            .unwrap()
            .neighbor(row)
            .unwrap()
            .is_dirty(),
        "a refused eviction keeps the dirty row"
    );
    assert_session_bookkeeping(&dirty);
}

#[test]
fn large_build_sessions_free_their_entries_off_the_dropping_thread() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    const NAMESPACES: u64 = 64;
    let item = Arc::new(Item::<Cosine>::new(vec![1.0, 0.0]));
    let session = |payload_bytes| {
        let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 40).unwrap());
        for physical_index_id in 0..NAMESPACES {
            let identity = session_identity(DataScope::LegacyUnscoped, 86 + physical_index_id);
            let mut cache = session.take_cache(&identity, 8, 4).unwrap();
            cache.put_item(0, 1, Some(Arc::clone(&item)), payload_bytes);
            cache.put_simhash(1, None);
            session.restore_cache(identity, cache);
        }
        session.admit_entity();
        // One unflushed row and one unadmitted entity in the first namespace.
        let identity = session_identity(DataScope::LegacyUnscoped, 86);
        let row = MutationOpCache::<Cosine>::node_row_id(0, 1);
        let mut cache = session.take_cache(&identity, 8, 4).unwrap();
        cache.install_loaded_neighbor(row, NeighborRowValue::KnownAbsent);
        cache
            .stage_loaded_neighbor(row, neighbors(1, vec![2]))
            .unwrap();
        session.restore_cache(identity.clone(), cache);
        session.record_entity_changes(&identity, 1, [row]);
        assert!(session.has_dirty_neighbors());
        assert_eq!(
            session.victims.items.len(),
            usize::try_from(NAMESPACES).unwrap()
        );
        assert_session_bookkeeping(&session);
        session
    };

    // A small session keeps its state and frees it inline, before `drop` returns.
    let mut small = session(8);
    assert!(small.free_state_in_background().is_none());
    assert_eq!(small.caches.len(), usize::try_from(NAMESPACES).unwrap());
    drop(small);
    assert_eq!(Arc::strong_count(&item), 1);

    // A large one hands its entries, eviction index, dirty set, and entity
    // journal to another thread, which frees them while the session lives.
    let mut large = session(VECTOR_BUILD_SESSION_BACKGROUND_DROP_BYTES);
    assert!(large.retained_bytes().unwrap() >= VECTOR_BUILD_SESSION_BACKGROUND_DROP_BYTES);
    let freeing = large
        .free_state_in_background()
        .expect("a large session frees on another thread");
    assert_ne!(freeing.thread().id(), std::thread::current().id());
    assert!(large.caches.is_empty());
    assert!(large.victims.items.is_empty());
    assert!(large.victims.neighbors.is_empty());
    assert!(large.victims.simhashes.is_empty());
    assert!(large.dirty.is_empty());
    assert!(large.entity_changes.is_empty());
    assert_eq!(large.retained_bytes().unwrap(), 0);
    assert_session_bookkeeping(&large);
    freeing.join().unwrap();
    assert_eq!(
        Arc::strong_count(&item),
        1,
        "the freeing thread dropped every entry"
    );
    drop(large);

    // Dropping a large session hands its state off the same way.
    drop(session(VECTOR_BUILD_SESSION_BACKGROUND_DROP_BYTES));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while Arc::strong_count(&item) > 1 {
        assert!(
            std::time::Instant::now() < deadline,
            "a background drop frees the session's entries"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

#[test]
fn build_session_stats_reset_without_dropping_state() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    let identity = session_identity(DataScope::LegacyUnscoped, 83);
    let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 20).unwrap());
    let mut cache = session.take_cache(&identity, 8, 4).unwrap();
    cache.put_item(0, 1, None, 8);
    assert!(cache.item(0, 1).is_some());
    assert!(cache.item(0, 2).is_none());
    session.restore_cache(identity, cache);
    assert_eq!(session.stats().item_hits(), 1);
    assert_eq!(session.stats().item_misses(), 1);

    session.reset_stats();

    assert_eq!(session.stats(), VectorBuildSessionStats::default());
    assert_eq!(session.item_count(), 1);
}

/// Recomputes every session-level index by scanning namespaces.
///
/// Attached namespaces must be non-empty and hold no unfolded telemetry, and
/// the running totals, victim index, and dirty set must equal the scan.
fn assert_session_bookkeeping<D: Distance>(session: &VectorBuildSession<D>) {
    let mut footprint = SessionFootprint::default();
    let mut victims = SessionVictims::default();
    let mut dirty = BTreeSet::new();
    for (identity, cache) in &session.caches {
        assert!(
            cache.item_count() + cache.neighbor_count() + cache.simhash_count() > 0,
            "an attached namespace retains an entry"
        );
        assert_eq!(cache.stats, VectorBuildSessionStats::default());
        footprint.items += cache.item_count();
        footprint.neighbors += cache.neighbor_count();
        footprint.simhashes += cache.simhash_count();
        footprint.payload_bytes += cache.retained_payload_bytes as u128;
        for victim in VectorBuildSession::<D>::namespace_victims(identity, cache) {
            assert!(victims.of_kind(victim.kind).insert(victim));
        }
        if cache.oldest_dirty_neighbor().is_some() {
            dirty.insert(identity.clone());
        }
    }
    assert_eq!(session.footprint, footprint);
    assert_eq!(session.victims.items, victims.items);
    assert_eq!(session.victims.neighbors, victims.neighbors);
    assert_eq!(session.victims.simhashes, victims.simhashes);
    assert_eq!(session.dirty, dirty);
}

/// Returns the recency of every attached entry, asserting each is unique.
fn entry_touches<D: Distance>(session: &VectorBuildSession<D>) -> BTreeSet<CacheSequence> {
    let touches = session
        .caches
        .values()
        .flat_map(|cache| {
            assert_recency_is_consistent(cache);
            cache
                .items
                .iter()
                .map(|(_, cached)| cached.last_touch)
                .chain(
                    cache
                        .neighbor_rows
                        .iter()
                        .map(|(_, cached)| cached.last_touch()),
                )
                .chain(cache.simhashes.iter().map(|(_, cached)| cached.last_touch))
        })
        .collect::<BTreeSet<_>>();
    assert_eq!(
        touches.len(),
        session.item_count() + session.neighbor_count() + session.simhash_count()
    );
    touches
}

#[test]
fn build_session_entry_overheads_cover_their_structures() {
    use crate::search::vector::distance::Cosine;
    use core::mem::size_of;

    // A hash-map slot holds its key, its value, and one control byte, and a
    // table is at most seven-eighths full. A recency order allocates at
    // most four entries per value. Every heap allocation carries at least
    // a 16-byte allocator header.
    const ALLOCATION_HEADER: usize = 16;
    let slot = |key: usize, value: usize| (key + value + 1) * 8 / 7;
    // An item shares one reference-counted decoded value and its vector buffer.
    let item = slot(size_of::<(u16, NodeId)>(), size_of::<CachedItem<Cosine>>())
        + 4 * size_of::<(CacheSequence, (u16, NodeId))>()
        + 2 * size_of::<usize>()
        + size_of::<Item<'static, Cosine>>()
        + 2 * ALLOCATION_HEADER;
    // A dirty neighbor row holds its original and current neighbor lists
    // and a dirty-set entry.
    let neighbor = slot(size_of::<NeighborRowId>(), size_of::<CachedNeighbor>())
        + 5 * size_of::<(CacheSequence, NeighborRowId)>()
        + 2 * ALLOCATION_HEADER;
    let simhash = slot(size_of::<NodeId>(), size_of::<CachedSimHash>())
        + 4 * size_of::<(CacheSequence, NodeId)>();
    for (kind, needed, charged) in [
        ("item", item, VECTOR_BUILD_SESSION_ITEM_OVERHEAD_BYTES),
        (
            "neighbor",
            neighbor,
            VECTOR_BUILD_SESSION_NEIGHBOR_OVERHEAD_BYTES,
        ),
        (
            "SimHash",
            simhash,
            VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES,
        ),
    ] {
        assert!(
            needed <= charged,
            "a {kind} entry needs {needed} bookkeeping bytes but is charged {charged}"
        );
    }
}

#[test]
fn build_session_namespace_overhead_covers_its_structures() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;
    use core::mem::size_of;

    // A hash-map slot holds its key, its value, and one control byte, and a
    // table is at most seven-eighths full. The smallest table has four
    // buckets plus a control group, the smallest recency order four
    // entries, and the smallest B-tree set one leaf.
    let slot = |key: usize, value: usize| (key + value + 1) * 8 / 7;
    let table = |key: usize, value: usize| 4 * (key + value) + 4 + 16;
    let order = |entry: usize| 4 * entry;
    let leaf = |key: usize| 16 + 11 * key;
    let identity = session_identity(DataScope::LegacyUnscoped, 1);
    let name = identity.physical_name().len();
    let namespace = slot(
        size_of::<VectorGenerationIdentity>(),
        size_of::<MutationOpCache<Cosine>>(),
    ) + name
        + 3 * (size_of::<SessionEvictionOrder>() + name)
        + size_of::<VectorGenerationIdentity>()
        + name
        + table(size_of::<(u16, NodeId)>(), size_of::<CachedItem<Cosine>>())
        + table(size_of::<NeighborRowId>(), size_of::<CachedNeighbor>())
        + table(size_of::<NodeId>(), size_of::<CachedSimHash>())
        + order(size_of::<(CacheSequence, (u16, NodeId))>())
        + order(size_of::<(CacheSequence, NeighborRowId)>())
        + leaf(size_of::<(CacheSequence, NeighborRowId)>())
        + order(size_of::<(CacheSequence, NodeId)>());
    assert!(
        namespace <= VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES,
        "a namespace needs {namespace} bookkeeping bytes"
    );
}

#[tokio::test]
async fn build_session_evicts_global_lru_across_namespaces_and_drops_emptied_ones() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;

    let identities = [91, 92, 93].map(|id| session_identity(DataScope::LegacyUnscoped, id));
    let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 20).unwrap());
    // Namespace 91 holds the two oldest entries; the others interleave.
    for (namespace, node_id) in [(0, 1), (0, 2), (1, 1), (2, 1), (1, 2), (2, 2)] {
        let identity = &identities[namespace];
        let mut cache = session.take_cache(identity, 8, 4).unwrap();
        cache.put_simhash(
            node_id,
            Some(crate::search::vector::SimHash::from_bits(node_id)),
        );
        session.restore_cache(identity.clone(), cache);
    }
    assert_eq!(session.caches.len(), 3);
    assert_session_bookkeeping(&session);

    let per_simhash = VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES + core::mem::size_of::<u64>();
    let budget = 2 * VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES + 4 * per_simhash;
    session.max_payload_bytes = budget;
    let db = session_test_db("vector-build-session-global-lru").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    session
        .enforce_limits(&MeasuredVectorTransaction::new(&transaction))
        .unwrap();

    assert!(
        !session.caches.contains_key(&identities[0]),
        "a namespace emptied by eviction is dropped and uncharged"
    );
    assert_eq!(session.caches.len(), 2);
    assert_eq!(session.simhash_count(), 4);
    assert_eq!(session.retained_bytes().unwrap(), budget);
    assert_eq!(session.stats().simhash_evictions(), 2);
    assert_session_bookkeeping(&session);
}

#[tokio::test]
async fn build_session_keeps_only_budgeted_namespaces_of_many_partitions() {
    use crate::encoding::v2::keys::scope::{DataScope, TenantId};
    use crate::search::vector::distance::Cosine;

    const TENANTS: u64 = 2_000;
    const KEPT: u64 = 64;
    let per_namespace = VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES
        + VECTOR_BUILD_SESSION_SIMHASH_OVERHEAD_BYTES
        + core::mem::size_of::<u64>();
    let kept_bytes = usize::try_from(KEPT).unwrap() * per_namespace;
    let mut session = VectorBuildSession::<Cosine>::new(
        NonZeroU64::new(u64::try_from(kept_bytes).unwrap()).unwrap(),
    );
    let db = session_test_db("vector-build-session-many-partitions").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    let tenant = |tenant: u64| {
        session_identity(
            DataScope::Tenant(TenantId::from_u128(u128::from(tenant))),
            1,
        )
    };
    for id in 0..TENANTS {
        let identity = tenant(id);
        let mut cache = session.take_cache(&identity, 8, 4).unwrap();
        cache.put_simhash(1, Some(crate::search::vector::SimHash::from_bits(1)));
        session.restore_cache(identity, cache);
        session.enforce_limits(&measured).unwrap();
    }

    assert_eq!(session.caches.len(), usize::try_from(KEPT).unwrap());
    assert_eq!(session.retained_bytes().unwrap(), kept_bytes);
    assert!((TENANTS - KEPT..TENANTS).all(|id| session.caches.contains_key(&tenant(id))));
    assert_eq!(session.stats().simhash_evictions(), TENANTS - KEPT);
    assert_session_bookkeeping(&session);
}

/// One random transition of a build session for the bookkeeping model.
#[derive(Debug, Clone)]
enum SessionOp {
    Item { namespace: u64, node_id: NodeId },
    SimHash { namespace: u64, node_id: NodeId },
    Neighbor { namespace: u64, node_id: NodeId },
    Stage { namespace: u64, node_id: NodeId },
    Enforce { budget: usize },
    Flush,
    Admit,
    Discard,
}

fn session_op() -> impl Strategy<Value = SessionOp> {
    let target = || (0_u64..4, 1_u64..8);
    prop_oneof![
        target().prop_map(|(namespace, node_id)| SessionOp::Item { namespace, node_id }),
        target().prop_map(|(namespace, node_id)| SessionOp::SimHash { namespace, node_id }),
        target().prop_map(|(namespace, node_id)| SessionOp::Neighbor { namespace, node_id }),
        target().prop_map(|(namespace, node_id)| SessionOp::Stage { namespace, node_id }),
        (0_usize..4 * VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES)
            .prop_map(|budget| SessionOp::Enforce { budget }),
        Just(SessionOp::Flush),
        Just(SessionOp::Admit),
        Just(SessionOp::Discard),
    ]
}

/// Applies one entity mutation to a namespace the way planning does.
fn mutate_session_namespace<D: Distance>(
    session: &mut VectorBuildSession<D>,
    namespace: u64,
    node_id: NodeId,
    mutate: impl FnOnce(&mut MutationOpCache<D>),
) {
    use crate::encoding::v2::keys::scope::DataScope;

    let identity = session_identity(DataScope::LegacyUnscoped, 200 + namespace);
    let mut cache = session.take_cache(&identity, 8, 4).unwrap();
    cache.begin_entity();
    mutate(&mut cache);
    let changed = cache.finish_entity_changes();
    session.restore_cache(identity.clone(), cache);
    session.record_entity_changes(&identity, node_id, changed);
}

proptest! {
    #[test]
    fn build_session_bookkeeping_matches_a_namespace_scan(
        ops in prop::collection::vec(session_op(), 1..48),
    ) {
        use crate::search::vector::distance::Cosine;
        type Cache = MutationOpCache<Cosine>;
        const UNBOUNDED: usize = 1 << 20;

        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let db = session_test_db("vector-build-session-bookkeeping").await;
                let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
                let measured = MeasuredVectorTransaction::new(&transaction);
                let mut session = VectorBuildSession::<Cosine>::new(
                    NonZeroU64::new(u64::try_from(UNBOUNDED).unwrap()).unwrap(),
                );
                for op in ops {
                    match op {
                        SessionOp::Item { namespace, node_id } => {
                            mutate_session_namespace(&mut session, namespace, node_id, |cache| {
                                cache.put_item(0, node_id, None, 8);
                            });
                        }
                        SessionOp::SimHash { namespace, node_id } => {
                            mutate_session_namespace(&mut session, namespace, node_id, |cache| {
                                cache.put_simhash(
                                    node_id,
                                    Some(crate::search::vector::SimHash::from_bits(node_id)),
                                );
                            });
                        }
                        SessionOp::Neighbor { namespace, node_id } => {
                            mutate_session_namespace(&mut session, namespace, node_id, |cache| {
                                cache.install_loaded_neighbor(
                                    Cache::node_row_id(0, node_id),
                                    neighbors(node_id, vec![node_id + 8]),
                                );
                            });
                        }
                        SessionOp::Stage { namespace, node_id } => {
                            mutate_session_namespace(&mut session, namespace, node_id, |cache| {
                                let row = Cache::node_row_id(0, node_id);
                                if cache.contains_neighbor(row) {
                                    cache
                                        .stage_loaded_neighbor(
                                            row,
                                            neighbors(node_id, vec![node_id + 9]),
                                        )
                                        .unwrap();
                                }
                            });
                        }
                        SessionOp::Enforce { budget } => {
                            session.max_payload_bytes = budget;
                            let before = entry_touches(&session);
                            session.enforce_limits(&measured).unwrap();
                            let after = entry_touches(&session);
                            session.max_payload_bytes = UNBOUNDED;
                            assert!(session.retained_bytes().unwrap() <= budget);
                            assert!(after.is_subset(&before));
                            let newest_evicted = before.difference(&after).last();
                            assert!(
                                newest_evicted
                                    .zip(after.first())
                                    .is_none_or(|(evicted, kept)| evicted < kept),
                                "eviction removes the globally least recent entries"
                            );
                        }
                        SessionOp::Flush => {
                            session.flush_all(&measured).unwrap();
                            assert!(!session.has_dirty_neighbors());
                        }
                        SessionOp::Admit => session.admit_entity(),
                        SessionOp::Discard => {
                            session.flush_all(&measured).unwrap();
                            session.discard_entity();
                        }
                    }
                    assert_session_bookkeeping(&session);
                }
            });
    }
}

proptest! {
    #[test]
    fn targeted_invalidation_matches_a_full_scan_model(
        entries in prop::collection::vec((0_u16..6, 1_u64..6, any::<bool>()), 0..48),
        victim in 1_u64..6,
    ) {
        type Cache = MutationOpCache<crate::search::vector::distance::Cosine>;
        let mut cache = Cache::default();
        let mut items = BTreeSet::new();
        let mut rows = BTreeSet::new();
        for (layer, node_id, neighbor) in entries {
            if neighbor {
                cache.install_loaded_neighbor(
                    Cache::node_row_id(layer, node_id),
                    NeighborRowValue::KnownAbsent,
                );
                rows.insert((layer, node_id));
            } else {
                cache.put_item(layer, node_id, None, 1);
                items.insert((layer, node_id));
            }
        }
        cache.invalidate_items(victim);
        cache.invalidate_neighbors(victim);
        items.retain(|(_, node_id)| *node_id != victim);
        rows.retain(|(_, node_id)| *node_id != victim);
        for layer in 0..6 {
            for node_id in 1..6 {
                prop_assert_eq!(
                    cache.items.contains_key(&(layer, node_id)),
                    items.contains(&(layer, node_id))
                );
                prop_assert_eq!(
                    cache.contains_neighbor(Cache::node_row_id(layer, node_id)),
                    rows.contains(&(layer, node_id))
                );
            }
        }
        prop_assert_eq!(cache.item_count(), items.len());
        prop_assert_eq!(cache.neighbor_count(), rows.len());
        assert_recency_is_consistent(&cache);
        prop_assert_eq!(cache.retained_payload_bytes().unwrap(), items.len());
    }
}

proptest! {
    #[test]
    fn random_neighbor_operations_match_the_reference_model(
        operations in prop::collection::vec((0_u8..6, 1_u64..=4, 0_u8..=8), 0..128),
    ) {
        let mut cache = MutationOpCache::<crate::search::vector::distance::Cosine>::default();
        let mut reference = HashMap::<NodeId, ReferenceNeighbor>::new();
        let mut next_touch = 0_u64;

        for (operation, node_id, value_token) in operations {
            let row = MutationOpCache::<crate::search::vector::distance::Cosine>::node_row_id(
                0,
                node_id,
            );
            let value = generated_value(node_id, value_token);
            match operation {
                0 => {
                    let installed = cache.install_loaded_neighbor(row, value.clone());
                    let expected = match reference.entry(node_id) {
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            entry.insert(ReferenceNeighbor::clean(value, next_touch));
                            next_touch += 1;
                            true
                        }
                        std::collections::hash_map::Entry::Occupied(_) => false,
                    };
                    prop_assert_eq!(installed, expected);
                }
                1 => {
                    let result = cache.stage_loaded_neighbor(row, value.clone());
                    let Some(cached) = reference.get_mut(&node_id) else {
                        prop_assert!(result.is_err());
                        next_touch += 1;
                        assert_matches_reference(&cache, &reference);
                        continue;
                    };
                    prop_assert!(result.is_ok());
                    cached.stage(value, next_touch);
                    next_touch += 1;
                }
                2 => {
                    cache.mark_neighbor_flushed(row);
                    reference
                        .get_mut(&node_id)
                        .into_iter()
                        .for_each(ReferenceNeighbor::mark_flushed);
                }
                3 => {
                    prop_assert_eq!(
                        cache.remove_neighbor(row).is_some(),
                        reference.remove(&node_id).is_some(),
                    );
                }
                4 => match cache.prove_new_neighbor_row(row) {
                    Ok(proof) => {
                        prop_assert!(!reference.contains_key(&node_id));
                        cache.stage_new_neighbor(proof, value.clone());
                        let mut cached = ReferenceNeighbor::clean(
                            NeighborRowValue::KnownAbsent,
                            next_touch,
                        );
                        cached.stage(value, next_touch);
                        reference.insert(node_id, cached);
                        next_touch += 1;
                    }
                    Err(_) => prop_assert!(reference.contains_key(&node_id)),
                },
                5 => {
                    let touched = cache.touched_neighbor(row).map(CachedNeighbor::current);
                    let expected = reference.get_mut(&node_id).map(|cached| {
                        cached.last_touch = next_touch;
                        next_touch += 1;
                        &cached.current
                    });
                    prop_assert_eq!(touched, expected);
                }
                _ => unreachable!("generated operation is in the closed 0..6 range"),
            }
            assert_matches_reference(&cache, &reference);
        }
    }
}

/// One transition of a [`RecencyMap`] and its ordered-set model.
#[derive(Debug, Clone)]
enum RecencyOp {
    /// Caches a key at a touch newer than every other.
    Insert(NodeId),
    /// Touches a key, if cached, at a touch newer than every other.
    Touch(NodeId),
    /// Caches a key at a touch older than every earlier one, as after
    /// another namespace renumbered the session's sequence.
    Older(NodeId),
    /// Stamps a key, cached or not, with a touch of the small range that
    /// renumbering also assigns, so that touches tie across keys, repeat
    /// stale entries, sort anywhere among the settled ones, and equal the
    /// horizon.
    At(NodeId, u64),
    Remove(NodeId),
    Renumber,
    /// Changes a cached key's value in place, restamping it newer than
    /// every other, as staging a neighbor row does.
    Restamp(NodeId),
    /// Changes a cached key's value in place without restamping it, as
    /// marking a neighbor row flushed does.
    Rewrite(NodeId),
}

#[test]
#[should_panic(expected = "a modified recency-map value is cached")]
fn recency_map_refuses_to_modify_an_uncached_value() {
    RecencyMap::<NodeId, CachedSimHash>::default().modify(&7, |_| {});
}

#[test]
#[should_panic(expected = "a recency-map replacement records a fresh touch")]
fn recency_map_refuses_a_replacement_at_the_replaced_touch() {
    let mut map = RecencyMap::<NodeId, CachedSimHash>::default();
    let cached = CachedSimHash {
        value: None,
        last_touch: CacheSequence(3),
    };
    assert!(map.insert(7, cached).is_none());
    map.insert(7, cached);
}

fn recency_op() -> impl Strategy<Value = RecencyOp> {
    prop_oneof![
        (0_u64..24).prop_map(RecencyOp::Insert),
        (0_u64..24).prop_map(RecencyOp::Touch),
        (0_u64..24).prop_map(RecencyOp::Older),
        (0_u64..24, 0_u64..32).prop_map(|(key, touch)| RecencyOp::At(key, touch)),
        (0_u64..24).prop_map(RecencyOp::Remove),
        Just(RecencyOp::Renumber),
        (0_u64..24).prop_map(RecencyOp::Restamp),
        (0_u64..24).prop_map(RecencyOp::Rewrite),
    ]
}

proptest! {
    /// The lazily settled order reports exactly what an ordered set of
    /// `(touch, key)` reports, and stays within its compaction and
    /// allocation bounds.
    #[test]
    fn recency_map_orders_values_like_an_ordered_set(
        ops in prop::collection::vec(recency_op(), 0..400),
    ) {
        let mut map = RecencyMap::<NodeId, CachedSimHash>::default();
        let mut model = BTreeMap::<NodeId, CacheSequence>::new();
        let (mut newer, mut older) = (1_u64 << 40, (1_u64 << 40) - 1);
        let simhash = |last_touch| CachedSimHash { value: None, last_touch };
        for op in ops {
            match op {
                RecencyOp::Insert(key) => {
                    let touch = CacheSequence(newer);
                    newer += 1;
                    map.insert(key, simhash(touch));
                    model.insert(key, touch);
                }
                RecencyOp::Touch(key) => {
                    let touch = CacheSequence(newer);
                    newer += 1;
                    let touched = map.touch(key, touch).map(|cached| cached.last_touch);
                    let expected = model.get_mut(&key).map(|last_touch| {
                        *last_touch = touch;
                        touch
                    });
                    prop_assert_eq!(touched, expected);
                }
                RecencyOp::Older(key) => {
                    let touch = CacheSequence(older);
                    older -= 1;
                    map.insert(key, simhash(touch));
                    model.insert(key, touch);
                }
                RecencyOp::At(key, touch) => {
                    let touch = CacheSequence(touch);
                    match model.insert(key, touch) {
                        Some(_) => prop_assert!(map.touch(key, touch).is_some()),
                        None => prop_assert!(map.insert(key, simhash(touch)).is_none()),
                    }
                }
                RecencyOp::Remove(key) => {
                    prop_assert_eq!(map.remove(&key).is_some(), model.remove(&key).is_some());
                }
                RecencyOp::Renumber => {
                    let mut ranked = model
                        .iter()
                        .map(|(key, touch)| (*touch, *key))
                        .collect::<Vec<_>>();
                    ranked.sort_unstable();
                    model = (0_u64..)
                        .map(CacheSequence)
                        .zip(ranked)
                        .map(|(touch, (_, key))| (key, touch))
                        .collect();
                    map.renumber(|key| model[key]);
                }
                RecencyOp::Restamp(key) => {
                    let touch = CacheSequence(newer);
                    newer += 1;
                    if let Some(last_touch) = model.get_mut(&key) {
                        *last_touch = touch;
                        map.modify(&key, |cached| {
                            cached.value =
                                Some(crate::search::vector::SimHash::from_bits(key));
                            cached.last_touch = touch;
                        });
                        prop_assert_eq!(
                            map.get(&key).unwrap().value,
                            Some(crate::search::vector::SimHash::from_bits(key))
                        );
                    }
                }
                RecencyOp::Rewrite(key) => {
                    if model.contains_key(&key) {
                        map.modify(&key, |cached| cached.value = None);
                        prop_assert_eq!(map.get(&key).unwrap().value, None);
                    }
                }
            }
            let expected = model
                .iter()
                .map(|(key, touch)| (*touch, *key))
                .collect::<BTreeSet<_>>();
            prop_assert_eq!(map.oldest(), expected.first().copied());
            prop_assert_eq!(
                map.oldest_first()
                    .map(|(key, cached)| (cached.last_touch, key))
                    .collect::<Vec<_>>(),
                expected.into_iter().collect::<Vec<_>>()
            );
            prop_assert_eq!(map.len(), model.len());
            prop_assert!(map.order.len() <= 2 * map.len());
            prop_assert!(map.order.capacity() <= 4 * map.len().max(1));
        }
    }
}

/// Touches past the horizon record nothing until the settled entries run
/// out, when the order rebuilds from the values. A touch within the
/// horizon, as after another namespace renumbered the shared sequence,
/// sorts among the settled entries, and one that repeats a stale entry
/// revives that entry instead of doubling it.
#[test]
fn recency_order_settles_lazily() {
    let simhash = |touch| CachedSimHash {
        value: None,
        last_touch: CacheSequence(touch),
    };
    let entries = |map: &RecencyMap<NodeId, CachedSimHash>| {
        map.oldest_first()
            .map(|(key, cached)| (cached.last_touch, key))
            .collect::<VecDeque<_>>()
    };
    let settled = |entries: &[(u64, NodeId)]| {
        entries
            .iter()
            .map(|&(touch, key)| (CacheSequence(touch), key))
            .collect::<VecDeque<_>>()
    };
    let mut map = RecencyMap::<NodeId, CachedSimHash>::default();
    for (key, touch) in [(1, 10), (2, 20), (3, 30)] {
        map.insert(key, simhash(touch));
    }
    assert_eq!(map.order, settled(&[(10, 1)]));
    assert!(map.touch(3, CacheSequence(40)).is_some());
    assert!(map.touch(2, CacheSequence(50)).is_some());
    assert_eq!(map.order, settled(&[(10, 1)]));
    assert_eq!(entries(&map), settled(&[(10, 1), (40, 3), (50, 2)]));

    assert!(map.touch(1, CacheSequence(60)).is_some());
    assert_eq!(map.order, settled(&[(40, 3), (50, 2), (60, 1)]));
    assert_eq!(map.horizon, Some((CacheSequence(60), 1)));
    assert_eq!(map.oldest(), Some((CacheSequence(40), 3)));

    assert!(map.touch(2, CacheSequence(70)).is_some());
    assert_eq!(map.order, settled(&[(40, 3), (50, 2), (60, 1)]));
    assert_eq!(entries(&map), settled(&[(40, 3), (60, 1), (70, 2)]));
    assert!(map.touch(2, CacheSequence(50)).is_some());
    assert_eq!(map.order, settled(&[(40, 3), (50, 2), (60, 1)]));
    assert_eq!(entries(&map), settled(&[(40, 3), (50, 2), (60, 1)]));

    assert!(map.touch(1, CacheSequence(45)).is_some());
    assert_eq!(map.order, settled(&[(40, 3), (45, 1), (50, 2), (60, 1)]));
    assert_eq!(entries(&map), settled(&[(40, 3), (45, 1), (50, 2)]));
    assert!(map.touch(3, CacheSequence(80)).is_some());
    assert_eq!(map.order, settled(&[(45, 1), (50, 2), (60, 1)]));
    assert!(map.remove(&1).is_some());
    assert_eq!(map.order, settled(&[(50, 2), (60, 1)]));
    assert_eq!(entries(&map), settled(&[(50, 2), (80, 3)]));
    assert!(map.remove(&2).is_some());
    assert_eq!(map.order, settled(&[(80, 3)]));
    assert_eq!(map.horizon, Some((CacheSequence(80), 3)));
    assert!(map.remove(&3).is_some());
    assert!(map.order.is_empty() && map.oldest().is_none());
}

/// A value stamped again with the horizon's touch, after compaction took
/// its stale horizon entry out of the order, is listed there again: it
/// does not sort after the horizon, so nothing else would order it.
#[test]
fn recency_order_lists_a_touch_at_its_horizon() {
    let entries = |map: &RecencyMap<NodeId, CachedSimHash>| {
        map.oldest_first()
            .map(|(key, cached)| (cached.last_touch.0, key))
            .collect::<Vec<_>>()
    };
    let mut map = RecencyMap::<NodeId, CachedSimHash>::default();
    for (key, touch) in [(1, 10), (2, 20), (3, 30), (4, 40)] {
        map.insert(
            key,
            CachedSimHash {
                value: None,
                last_touch: CacheSequence(touch),
            },
        );
    }
    assert!(map.touch(1, CacheSequence(50)).is_some());
    assert_eq!(map.horizon, Some((CacheSequence(50), 1)));
    assert_eq!(map.order.len(), 4);

    // The horizon entry goes stale, and compaction then drops it.
    assert!(map.touch(1, CacheSequence(60)).is_some());
    assert!(map.remove(&3).is_some() && map.remove(&4).is_some());
    assert!(map.touch(2, CacheSequence(25)).is_some());
    assert_eq!(map.order, VecDeque::from([(CacheSequence(25), 2)]));
    assert_eq!(map.horizon, Some((CacheSequence(50), 1)));
    assert_eq!(entries(&map), [(25, 2), (60, 1)]);

    assert!(map.touch(1, CacheSequence(50)).is_some());
    assert_eq!(
        map.order,
        VecDeque::from([(CacheSequence(25), 2), (CacheSequence(50), 1)])
    );
    assert_eq!(entries(&map), [(25, 2), (50, 1)]);
    assert!(map.touch(2, CacheSequence(70)).is_some());
    assert_eq!(map.oldest(), Some((CacheSequence(50), 1)));
    assert_eq!(entries(&map), [(50, 1), (70, 2)]);
}

/// Random touches keep the order's allocation within four entries per
/// value without reallocating each rebuild, and evicting to a tenth,
/// then to empty, shrinks it with the values while it keeps LRU order.
#[test]
fn recency_order_allocation_follows_its_values() {
    let within_bound =
        |map: &RecencyMap<NodeId, CachedSimHash>| map.order.capacity() <= 4 * map.len().max(1);
    let simhash_limit = u64::try_from(VECTOR_BUILD_SIMHASH_CACHE_LIMIT).unwrap();
    for values in [1, 3, 512, simhash_limit] {
        let mut map = RecencyMap::<NodeId, CachedSimHash>::default();
        let mut model = BTreeMap::<NodeId, CacheSequence>::new();
        let mut sequence = 0_u64;
        let mut stamp = || {
            sequence += 1;
            CacheSequence(sequence)
        };
        for node_id in 0..values {
            let touch = stamp();
            map.insert(
                node_id,
                CachedSimHash {
                    value: None,
                    last_touch: touch,
                },
            );
            model.insert(node_id, touch);
            assert!(within_bound(&map));
        }
        let mut random = 0x9E37_79B9_7F4A_7C15_u64;
        let mut capacity = map.order.capacity();
        let mut reallocations = 0;
        for _ in 0..16 * values {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let (node_id, touch) = ((random >> 33) % values, stamp());
            assert!(map.touch(node_id, touch).is_some());
            model.insert(node_id, touch);
            assert!(within_bound(&map), "{values} values");
            if map.order.capacity() != capacity {
                capacity = map.order.capacity();
                reallocations += 1;
            }
        }
        assert!(
            reallocations <= 4,
            "{values} values reallocated {reallocations} times"
        );
        for retained in [(values / 10).max(1), 0] {
            while map.len() as u64 > retained {
                let (touch, oldest) = map.oldest().unwrap();
                assert_eq!(model.remove(&oldest), Some(touch));
                assert!(map.remove(&oldest).is_some());
                assert!(
                    within_bound(&map),
                    "{values} values evicted to {}",
                    map.len()
                );
            }
            let mut expected = model
                .iter()
                .map(|(node_id, touch)| (*touch, *node_id))
                .collect::<Vec<_>>();
            expected.sort_unstable();
            assert_eq!(
                map.oldest_first()
                    .map(|(node_id, cached)| (cached.last_touch, node_id))
                    .collect::<Vec<_>>(),
                expected
            );
        }
        assert!(map.order.is_empty());
    }
}

#[test]
fn hits_and_replacements_defer_local_eviction() {
    let mut cache = MutationOpCache::<crate::search::vector::distance::Cosine>::default();
    for node_id in 1..=3 {
        cache.put_item(0, node_id, None, 1);
        cache.put_simhash(node_id, None);
    }
    assert!(matches!(cache.item(0, 1), Some(None)));
    cache.put_item(0, 2, None, 1);
    assert_eq!(cache.simhash(2), Some(None));
    assert_eq!(cache.simhash(1), Some(None));
    assert_recency_is_consistent(&cache);

    let evicted_items = std::iter::from_fn(|| {
        let (_, (_, node_id)) = cache.items.oldest()?;
        assert!(cache.evict_oldest_item());
        Some(node_id)
    })
    .collect::<Vec<_>>();
    assert_eq!(evicted_items, [3, 1, 2]);
    let evicted_simhashes = std::iter::from_fn(|| {
        let (_, node_id) = cache.simhashes.oldest()?;
        assert!(cache.evict_oldest_simhash());
        Some(node_id)
    })
    .collect::<Vec<_>>();
    assert_eq!(evicted_simhashes, [3, 2, 1]);
    assert!(!cache.evict_oldest_item());
    assert!(!cache.evict_oldest_simhash());
    assert_eq!(cache.retained_payload_bytes().unwrap(), 0);
    assert_eq!(
        (cache.stats.item_evictions, cache.stats.simhash_evictions),
        (3, 3)
    );
    assert!(cache.items.order.is_empty() && cache.simhashes.order.is_empty());
}

/// Hits, inserts, and staged rows across namespaces keep every entry
/// within the budget after each eviction, and every recency order within
/// its bound, while eviction flushes dirty rows it takes.
#[tokio::test]
async fn build_session_budget_holds_under_hit_and_insert_churn() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;
    type Cache = MutationOpCache<Cosine>;

    let db = session_test_db("vector-build-session-churn").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    let item = Arc::new(Item::<Cosine>::new(vec![1.0, 0.0]));
    let budget = 3 * VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES
        + 48 * (VECTOR_BUILD_SESSION_ITEM_OVERHEAD_BYTES + 16);
    let mut session =
        VectorBuildSession::<Cosine>::new(NonZeroU64::new(u64::try_from(budget).unwrap()).unwrap());
    let mut random = 0x9E37_79B9_7F4A_7C15_u64;
    for round in 0..300_u64 {
        let identity = session_identity(DataScope::LegacyUnscoped, 300 + round % 3);
        let mut cache = session.take_cache(&identity, 8, 4).unwrap();
        for _ in 0..64 {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let node_id = (random >> 33) % 96;
            let row = Cache::node_row_id(0, node_id);
            match random >> 60 {
                0..=8 => {
                    if cache.item(0, node_id).is_none() {
                        cache.put_item(0, node_id, Some(Arc::clone(&item)), 16);
                    }
                }
                9..=11 => {
                    if cache.simhash(node_id).is_none() {
                        cache.put_simhash(node_id, None);
                    }
                }
                12..=13 => {
                    if cache.touched_neighbor(row).is_none() {
                        cache.install_loaded_neighbor(row, NeighborRowValue::KnownAbsent);
                    }
                }
                _ => {
                    if cache.contains_neighbor(row) {
                        cache
                            .stage_loaded_neighbor(
                                row,
                                neighbors(node_id, vec![node_id + 100 + round]),
                            )
                            .unwrap();
                    }
                }
            }
        }
        assert_recency_is_consistent(&cache);
        session.restore_cache(identity, cache);
        session.admit_entity();
        session.enforce_limits(&measured).unwrap();
        assert!(session.retained_bytes().unwrap() <= budget);
        assert_session_bookkeeping(&session);
    }
    let stats = session.stats();
    assert!(stats.item_hits() > 0 && stats.neighbor_hits() > 0 && stats.simhash_hits() > 0);
    assert!(stats.item_evictions() > 0);
    assert!(stats.neighbor_evictions() > 0);
    assert!(stats.simhash_evictions() > 0);
    assert!(stats.dirty_neighbor_flushes() > 0);
}

/// Eviction under pressure never drops a staged row: without a
/// transaction it refuses, and with one every evicted dirty row is
/// written before it leaves the cache.
#[tokio::test]
async fn dirty_rows_survive_eviction_pressure() {
    use crate::encoding::v2::keys::scope::DataScope;
    use crate::search::vector::distance::Cosine;
    type Cache = MutationOpCache<Cosine>;

    let identity = session_identity(DataScope::LegacyUnscoped, 310);
    let staged = |node_id: NodeId| vec![node_id + 1_000, node_id + 2_000];
    let mut session = VectorBuildSession::<Cosine>::new(NonZeroU64::new(1 << 20).unwrap());
    let mut cache = session.take_cache(&identity, 8, 4).unwrap();
    for node_id in 0..64 {
        let row = Cache::node_row_id(0, node_id);
        let proof = cache.prove_new_neighbor_row(row).unwrap();
        cache.stage_new_neighbor(proof, neighbors(node_id, staged(node_id)));
        // Clean rows and hits interleave with the dirty rows' recency.
        cache.install_loaded_neighbor(
            Cache::node_row_id(0, node_id + 500),
            NeighborRowValue::KnownAbsent,
        );
        if node_id % 3 == 0 {
            assert!(cache
                .touched_neighbor(Cache::node_row_id(0, node_id / 2))
                .is_some());
        }
        cache.put_simhash(node_id, None);
    }
    session.restore_cache(identity.clone(), cache);
    session.admit_entity();
    let dirty_rows = |session: &VectorBuildSession<Cosine>| {
        (0..64)
            .filter(|node_id| {
                session
                    .caches
                    .get(&identity)
                    .and_then(|cache| cache.neighbor(Cache::node_row_id(0, *node_id)))
                    .is_some_and(CachedNeighbor::is_dirty)
            })
            .count()
    };

    assert!(matches!(
        session.shrink_to(0),
        Err(HelixDbError::InvariantViolation(_))
    ));
    assert_eq!(
        dirty_rows(&session),
        64,
        "a refused eviction keeps every dirty row"
    );
    assert_session_bookkeeping(&session);

    let db = session_test_db("vector-build-session-dirty-pressure").await;
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    let budget = VECTOR_BUILD_SESSION_NAMESPACE_OVERHEAD_BYTES
        + 8 * (VECTOR_BUILD_SESSION_NEIGHBOR_OVERHEAD_BYTES + 64);
    session.max_payload_bytes = budget;
    session.enforce_limits(&measured).unwrap();
    assert!(session.retained_bytes().unwrap() <= budget);
    let kept = dirty_rows(&session);
    assert!(kept < 64, "the budget evicted dirty rows");
    assert_eq!(
        session.stats().dirty_neighbor_flushes(),
        u64::try_from(64 - kept).unwrap(),
        "each evicted dirty row was flushed once"
    );
    assert_session_bookkeeping(&session);

    let keyspace = VectorRowKeyspace::from_allocated(
        identity.physical_name().to_string(),
        identity.physical_index_id(),
        identity.scope(),
    );
    let node_ids = (0..64).collect::<Vec<_>>();
    let read_rows = || async {
        VectorRows::new(&transaction, &keyspace)
            .layer0_neighbor_rows(&node_ids)
            .await
            .unwrap()
    };
    for (node_id, written) in node_ids.iter().zip(read_rows().await) {
        let row = Cache::node_row_id(0, *node_id);
        match session
            .caches
            .get(&identity)
            .and_then(|cache| cache.neighbor(row))
        {
            Some(cached) => {
                assert!(cached.is_dirty());
                assert_eq!(cached.current(), &neighbors(*node_id, staged(*node_id)));
                assert_eq!(written, None);
            }
            None => assert_eq!(written, Some(staged(*node_id))),
        }
    }

    session.flush_all(&measured).unwrap();
    assert_eq!(dirty_rows(&session), 0);
    assert!(read_rows()
        .await
        .into_iter()
        .zip(&node_ids)
        .all(|(written, node_id)| written == Some(staged(*node_id))));
}
