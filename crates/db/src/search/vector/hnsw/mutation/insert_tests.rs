use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;

use slatedb::IsolationLevel;

use super::super::session::VectorBuildSession;
use super::super::test_fixtures::{session_identity, session_test_db};
use super::super::FreshVectorBuildProof;
use super::*;
use crate::encoding::v2::keys::indexes::vector::{VectorEntryCandidateNodeKey, VectorKey};
use crate::search::vector::distance::Euclidean;
use crate::search::vector::test_support;
use crate::search::vector::unaligned_vector::UnalignedVector;

/// Every insert descends by the schedule the serial insert and the bulk
/// build wrote out before they shared one: greedy over
/// `node_layer.max(1) + 1..=top`, a layer-1 seed beam for a node on layer
/// 0 alone below an upper layer, then beams over `0..=node_layer.min(top)`.
#[test]
fn insert_descent_follows_the_serial_schedule() {
    for node_layer in 0..=crate::search::vector::hnsw::randomness::MAX_SELECTED_LAYER {
        for top in 0..=crate::search::vector::hnsw::randomness::MAX_SELECTED_LAYER {
            let wide = InsertDescent::new(node_layer, top);
            let narrow = InsertDescent::new(
                u8::try_from(node_layer).unwrap(),
                u8::try_from(top).unwrap(),
            );
            let greedy = (node_layer.max(1) + 1..=top).rev().collect::<Vec<_>>();
            let joined = (0..=node_layer.min(top)).rev().collect::<Vec<_>>();
            assert_eq!(wide.greedy_layers().collect::<Vec<_>>(), greedy);
            assert_eq!(
                narrow.greedy_layers().map(u16::from).collect::<Vec<_>>(),
                greedy
            );
            assert_eq!(wide.joined_layers().collect::<Vec<_>>(), joined);
            assert_eq!(
                narrow.joined_layers().map(u16::from).collect::<Vec<_>>(),
                joined
            );
            assert_eq!(wide.top_joined_layer(), node_layer.min(top));
            assert_eq!(wide.seeds_from_layer_one(), node_layer == 0 && top > 0);
            assert_eq!(narrow.seeds_from_layer_one(), node_layer == 0 && top > 0);
        }
    }
    let descent = InsertDescent::new(0_u16, 3);
    assert_eq!(descent.greedy_layers().collect::<Vec<_>>(), [3, 2]);
    assert!(descent.seeds_from_layer_one());
    assert_eq!(descent.joined_layers().collect::<Vec<_>>(), [0]);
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
    let index = VectorIndex::<Euclidean>::from_generation(&handle, Arc::default());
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
/// that built the graph, a cold session, and a session per upsert, attempts no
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
    let measured = MeasuredVectorTransaction::with_hooks(
        &transaction,
        crate::search::vector::seam::VectorSeam::armed(),
    );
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
        test_support::upsert(&index, &measured, node_id, &vector, Some(layer))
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
            UnalignedVector::from_slice(&vector).as_bytes()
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
    test_support::upsert(&index, &measured, 9, &replay_vector(9), None)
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

/// Under a seam that replaces exact replays, a replay takes the full path.
#[tokio::test]
async fn replays_under_a_replacing_seam_take_the_full_path() {
    let seam = crate::search::vector::seam::VectorSeam::armed();
    let mut session = replay_session().observed_by(seam.clone());
    let (db, index) = replay_graph("vector-replay-replace-scope", &mut session).await;
    seam.set_exact_replay(crate::search::vector::seam::ExactReplay::Replace);
    let transaction = db.begin(IsolationLevel::Snapshot).unwrap();
    let measured = MeasuredVectorTransaction::new(&transaction);
    index
        .stage_upsert_at_layer_with_session(
            &measured,
            9,
            &replay_vector(9),
            replay_layer(9),
            &mut session,
        )
        .await
        .unwrap();
    session.flush_all(&measured).unwrap();
    assert!(measured.measurement().unwrap().operations() > 0);
}
